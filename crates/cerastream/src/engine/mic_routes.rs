//! Read-only observation of exact, explicitly qualified microphone routes.

use std::fmt::Write;
use std::future::Future;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cerastream_core::config::AudioBackend;
use cerastream_core::sources::{AlsaPcmSpec, DeviceKind, DeviceRegistry};
use cerastream_ipc::constants::AUDIO_SILENCE_INPUT_ID;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::messages::StartParams;
use cerastream_ipc::mic_routes::{
    CheckMicRoutesParams, CheckMicRoutesResult as Verdict, MicRouteOperation,
};
#[cfg(test)]
use gstreamer as gst;
use tokio::time::Instant;

use super::audio::resolve_audio_device;
#[cfg(test)]
use super::audio::AudioSourceFactory;
use super::capture_resilience::StartOrigin;
use super::{audio_backend, audio_mix, Engine};
use crate::audio::{resolve_audio_plan, AudioPlan};

mod alsa;
mod bound;
pub(super) use bound::BoundAudio;
mod key;
mod native;
mod pipewire;
pub(super) use pipewire::read_bounded;
mod release;
pub(super) use release::RELEASE_WAIT;
pub(super) use release::{request_null, CaptureRelease};
#[cfg(test)]
#[path = "tests/mic_routes.rs"]
pub(super) mod tests;

type Family = [&'static str; 2];

struct Qualification {
    family: Family,
    revision: &'static str,
    configuration: &'static str,
    interface: &'static str,
    pcm: u32,
    prefix: &'static str,
    length: usize,
    stand_ins: &'static [&'static str],
}

// Adding rows requires a separate stock-service qualification on both backends.
const QUALIFICATIONS: &[Qualification] = &[];
pub(super) const BUDGET: Duration = Duration::from_secs(1);
pub(super) const VERIFIED_PROBE_MAX: Duration = Duration::from_secs(3);

pub(super) struct ProofState {
    root: PathBuf,
    rules: &'static [Qualification],
    key: [u8; 32],
    alsa_supported: bool,
    observer: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    after_snapshot: parking_lot::Mutex<Option<tests::ObservationPause>>,
    #[cfg(test)]
    synthetic_source: parking_lot::Mutex<Option<Arc<AudioSourceFactory>>>,
    #[cfg(test)]
    pub(super) synthetic_transport: Option<Arc<dyn cerastream_transport::Transport>>,
}

impl ProofState {
    pub(super) fn for_service() -> Option<Self> {
        if QUALIFICATIONS.is_empty() {
            return None;
        }
        Self::new(Path::new("/"), QUALIFICATIONS, key::service_key()?)
    }

    fn new(root: &Path, rules: &'static [Qualification], key: [u8; 32]) -> Option<Self> {
        if rules.is_empty() || key == [0; 32] {
            return None;
        }
        for directory in ["sys/bus/usb/devices", "sys/class/sound", "run/udev/data"] {
            std::fs::read_dir(root.join(directory)).ok()?;
        }
        Some(Self {
            root: std::fs::canonicalize(root).ok()?,
            rules,
            key,
            alsa_supported: root != Path::new("/") || alsa::service_supported(),
            observer: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(test)]
            after_snapshot: parking_lot::Mutex::new(None),
            #[cfg(test)]
            synthetic_source: parking_lot::Mutex::new(None),
            #[cfg(test)]
            synthetic_transport: None,
        })
    }

    fn pipewire_socket(&self) -> Option<PathBuf> {
        #[cfg(test)]
        if self.root != Path::new("/") {
            let fixture = self.root.join("pipewire.json");
            return fixture.is_file().then_some(fixture);
        }
        pipewire::service_socket()
    }

    fn alsa_ready(&self) -> bool {
        #[cfg(test)]
        if self.root != Path::new("/") {
            return true;
        }
        self.alsa_supported && alsa::service_profile()
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Route {
    card: u32,
    id: String,
    pcm: u32,
    attachment: Option<Attachment>,
    pipewire: Option<pipewire::DeviceReport>,
}

#[derive(Clone, PartialEq, Eq)]
struct Attachment {
    path: PathBuf,
    control_generation: u64,
    usb_address: (u32, u32),
}

impl Route {
    fn matches_alsa(&self, selection: &str) -> bool {
        let Some((plugin, address)) = selection.split_once(':') else {
            return false;
        };
        if !matches!(plugin, "hw" | "plughw") {
            return false;
        }
        if let Some(named) = address.strip_prefix("CARD=") {
            named.split_once(",DEV=").is_some_and(|(id, pcm)| {
                id == self.id
                    && id.bytes().next().is_some_and(|b| b.is_ascii_alphabetic())
                    && decimal(pcm) == Some(self.pcm)
            })
        } else {
            address.split_once(',').is_some_and(|(card, pcm)| {
                decimal(card) == Some(self.card) && decimal(pcm) == Some(self.pcm)
            })
        }
    }
}

fn decimal(value: &str) -> Option<u32> {
    let number: u32 = value.parse().ok()?;
    (number.to_string() == value).then_some(number)
}

fn open_nonce() -> Option<String> {
    let mut bytes = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .ok()?
        .read_exact(&mut bytes)
        .ok()?;
    let mut name = String::from("cerastream-verified-");
    for byte in bytes {
        write!(&mut name, "{byte:02x}").ok()?;
    }
    Some(name)
}

#[derive(PartialEq, Eq)]
struct Target {
    selection: String,
    address: Address,
}

#[derive(PartialEq, Eq)]
enum Address {
    Alsa { listed_card: Option<String> },
    PipewireNode { name: String, serial: u64 },
    Direct(AudioBackend),
}

impl Target {
    fn matches_alsa(&self, route: &Route) -> bool {
        route.matches_alsa(&self.selection)
            || (route.attachment.is_some()
                && !self.selection.contains(',')
                && match &self.address {
                    Address::Alsa { listed_card } => listed_card.as_ref() == Some(&route.id),
                    Address::Direct(AudioBackend::Alsa) => {
                        self.selection == format!("hw:CARD={}", route.id)
                    }
                    Address::PipewireNode { .. } | Address::Direct(AudioBackend::Pipewire) => false,
                })
    }
}

struct Observed {
    proofs: Vec<String>,
    routes: Vec<BoundRoute>,
}

#[derive(Clone, PartialEq, Eq)]
struct BoundRoute {
    selection: String,
    native: Route,
    pipewire: Option<pipewire::Route>,
}

pub(super) fn unavailable() -> EngineError {
    EngineError::ParamsInvalid("mic-route-proof-unavailable".into())
}

fn check(
    snapshot: &native::Snapshot,
    targets: &[Target],
    graph: Option<&pipewire::Registry>,
    expected: Option<&[String]>,
) -> Result<Observed, Verdict> {
    let mut proofs = Vec::with_capacity(targets.len());
    let mut routes = Vec::with_capacity(targets.len());
    for (index, target) in targets.iter().enumerate() {
        let node = match &target.address {
            Address::Alsa { .. } | Address::Direct(AudioBackend::Alsa) => None,
            Address::PipewireNode { name, serial } => Some(
                graph
                    .and_then(|g| g.route(name, *serial))
                    .ok_or(Verdict::Unavailable)?,
            ),
            Address::Direct(AudioBackend::Pipewire) => Some(
                graph
                    .and_then(|g| g.route_for(&target.selection, &snapshot.routes))
                    .ok_or(Verdict::Unavailable)?,
            ),
        };
        let mut matching = snapshot.routes.iter().filter(|route| match &node {
            None => target.matches_alsa(route),
            Some(node) => {
                (route.card, route.pcm) == (node.card, node.pcm)
                    && (!target.selection.contains(',') || route.matches_alsa(&target.selection))
            }
        });
        let Some(route) = matching.next() else {
            return Err(Verdict::Unavailable);
        };
        if matching.next().is_some() {
            return Err(Verdict::Ambiguous);
        }
        if let Some(node) = &node {
            if route.pipewire.as_ref() != Some(&node.report) {
                return Err(Verdict::Unavailable);
            }
        }
        let proof = route_proof(
            snapshot,
            route,
            expected.map(|proofs| proofs[index].as_str()),
        )?;
        proofs.push(proof.clone());
        routes.push(BoundRoute {
            selection: target.selection.clone(),
            native: route.clone(),
            pipewire: node,
        });
    }
    Ok(Observed { proofs, routes })
}

fn route_proof<'a>(
    snapshot: &'a native::Snapshot,
    route: &Route,
    expected: Option<&str>,
) -> Result<&'a String, Verdict> {
    let participant = route
        .attachment
        .as_ref()
        .and_then(|attachment| snapshot.participants.get(&attachment.path))
        .ok_or(Verdict::Unavailable)?;
    let proof = participant.proof.as_ref().ok_or(Verdict::Unavailable)?;
    let retained = expected.unwrap_or(proof);
    let mut matches = 0;
    for member in snapshot
        .participants
        .values()
        .filter(|member| member.family == participant.family)
    {
        let Some(current) = &member.proof else {
            return Err(Verdict::Unavailable);
        };
        matches += usize::from(current == retained);
    }
    if matches > 1 {
        return Err(Verdict::Ambiguous);
    }
    if proof != retained {
        return Err(Verdict::Mismatch);
    }
    Ok(proof)
}

fn local_legs(params: &CheckMicRoutesParams) -> Result<Vec<String>, EngineError> {
    if let Some(inputs) = &params.audio.inputs {
        audio_mix::validate(Some(&params.audio), params.network)?;
        return Ok(inputs
            .iter()
            .map(audio_mix::capture_key)
            .filter(|key| !matches!(*key, "embedded" | AUDIO_SILENCE_INPUT_ID))
            .map(str::to_owned)
            .collect());
    }
    match resolve_audio_plan(
        params.audio.mode,
        params.audio.device.as_deref(),
        params.network,
    ) {
        Ok(AudioPlan::Device { device }) => Ok(vec![device]),
        Ok(AudioPlan::Disabled | AudioPlan::NetworkEmbedded | AudioPlan::Silence) => Ok(Vec::new()),
        Err(_) => Err(EngineError::ParamsInvalid(
            "mic-route-device-required".into(),
        )),
    }
}

fn start_targets(
    params: &CheckMicRoutesParams,
    registry: &DeviceRegistry,
    legs: &[String],
    backend: AudioBackend,
) -> Option<Vec<Target>> {
    audio_mix::validate_devices(
        Some(&params.audio),
        registry,
        StartOrigin::Operator,
        &|key| backend == AudioBackend::Alsa && alsa_roster_card(key, registry).is_some(),
    )
    .ok()?;
    legs.iter()
        .map(|leg| {
            let address = match backend {
                AudioBackend::Alsa => Address::Alsa {
                    listed_card: alsa_roster_card(leg, registry),
                },
                AudioBackend::Pipewire => {
                    let resolved = resolve_audio_device(backend, leg, registry).ok()?;
                    let mut matching = registry.list().into_iter().filter_map(|row| {
                        let identity = row.pipewire_node.as_ref()?;
                        (identity.target_object() == Some(resolved.target())).then_some(identity)
                    });
                    let identity = matching.next()?;
                    if matching.next().is_some() {
                        return None;
                    }
                    Address::PipewireNode {
                        name: identity.node_name.clone()?,
                        serial: identity.object_serial.as_deref()?.parse().ok()?,
                    }
                }
            };
            Some(Target {
                selection: leg.clone(),
                address,
            })
        })
        .collect()
}

fn alsa_roster_card(selection: &str, registry: &DeviceRegistry) -> Option<String> {
    let classified = AlsaPcmSpec::classify(selection);
    let card = classified.card_id()?;
    let canonical = format!("hw:CARD={card}");
    registry.list().into_iter().find_map(|row| {
        (row.kind == DeviceKind::Audio
            && row.id == canonical
            && row.alsa_card_id.as_deref() == Some(card))
        .then(|| card.to_owned())
    })
}

fn observe(
    state: &ProofState,
    targets: &[Target],
    socket: Option<&Path>,
    deadline: Instant,
    expected: Option<&[String]>,
) -> Option<Result<Observed, Verdict>> {
    let snapshot = || {
        let mut current = native::snapshot(&state.root, state.rules, &state.key)?;
        current.routes.retain(|route| {
            socket.is_some() || targets.iter().any(|target| target.matches_alsa(route))
        });
        let graph = match socket {
            Some(socket) => Some(pipewire::Registry::read(&state.root, socket, deadline)?),
            None => None,
        };
        let checked = check(&current, targets, graph.as_ref(), expected);
        Some((current, checked))
    };
    let before = snapshot()?;
    #[cfg(test)]
    let pause = state.after_snapshot.lock().take();
    #[cfg(test)]
    if let Some(pause) = pause {
        pause.reached.send(()).ok()?;
        pause.resume.recv_timeout(Duration::from_secs(3)).ok()?;
    }
    let after = snapshot()?;
    if before.0 != after.0 {
        return None;
    }
    match (before.1, after.1) {
        (Ok(before), Ok(after)) if before.routes == after.routes => Some(Ok(after)),
        (Err(before), Err(after)) if before == after => Some(Err(after)),
        _ => None,
    }
}

async fn before_deadline<T>(
    deadline: Instant,
    work: impl Future<Output = Option<T>>,
    unavailable: T,
) -> T {
    match tokio::time::timeout_at(deadline, work).await {
        Ok(Some(result)) if Instant::now() < deadline => result,
        _ => unavailable,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ObservationEpoch {
    backend: AudioBackend,
    roster: AudioBackend,
    generation: u64,
}

impl Engine {
    pub(super) async fn bind_mic_start(
        &self,
        params: &StartParams,
        proofs: Vec<String>,
    ) -> Result<Option<Arc<BoundAudio>>, EngineError> {
        let deadline = Instant::now() + BUDGET;
        let Some(audio) = params.audio.clone() else {
            return if proofs.is_empty() {
                Ok(Some(Arc::new(BoundAudio::no_local())))
            } else {
                Err(unavailable())
            };
        };
        let network = super::capture::capture_intent_from_pipeline(&params.pipeline)
            .is_ok_and(|intent| super::capture::network_leg(intent).is_some());
        let request = CheckMicRoutesParams {
            audio,
            network,
            operation: MicRouteOperation::Verify { expected: proofs },
        };
        let legs = local_legs(&request)?;
        if request
            .operation
            .expected()
            .is_none_or(|proofs| proofs.len() != legs.len())
        {
            return Err(EngineError::ParamsInvalid("mic-route-proof-count".into()));
        }
        if legs.is_empty() {
            return Ok(Some(Arc::new(BoundAudio::no_local())));
        }
        let state = self.mic_proof.clone().ok_or_else(unavailable)?;
        let (epoch, observed) = self
            .observe_mic_routes(Arc::clone(&state), request, legs, deadline)
            .await
            .map_err(|verdict| match verdict {
                Verdict::Ambiguous => {
                    EngineError::ParamsInvalid("mic-route-proof-ambiguous".into())
                }
                Verdict::Mismatch => EngineError::ParamsInvalid("mic-route-proof-mismatch".into()),
                _ => unavailable(),
            })?;
        Ok(Some(Arc::new(BoundAudio::new(
            state,
            self.device_registry(),
            epoch.backend,
            observed,
        ))))
    }

    fn mic_backend(&self, params: Option<&CheckMicRoutesParams>) -> Option<ObservationEpoch> {
        let default = self.cfg.try_lock()?.audio.backend;
        let backend = audio_backend::effective_audio_backend(default, params.map(|p| &p.audio));
        let (roster, generation) = self.audio_monitor.try_lock()?.observed_generation()?;
        Some(ObservationEpoch {
            backend,
            roster,
            generation,
        })
    }

    pub(super) fn mic_routes_ready(&self) -> bool {
        self.mic_proof
            .as_ref()
            .zip(self.mic_backend(None))
            .is_some_and(|(state, _)| state.alsa_ready() || state.pipewire_socket().is_some())
    }

    pub(super) async fn check_mic_routes_impl(
        &self,
        params: CheckMicRoutesParams,
    ) -> Result<Verdict, EngineError> {
        let deadline = Instant::now() + BUDGET;
        let legs = local_legs(&params)?;
        if params
            .operation
            .expected()
            .is_some_and(|expected| expected.len() != legs.len())
        {
            return Err(EngineError::ParamsInvalid("mic-route-proof-count".into()));
        }
        if legs.is_empty() {
            return Ok(Verdict::NotRequired);
        }
        let Some(state) = self.mic_proof.clone() else {
            return Ok(Verdict::Unavailable);
        };
        Ok(
            match self.observe_mic_routes(state, params, legs, deadline).await {
                Ok((_, checked)) => Verdict::Checked {
                    proofs: checked.proofs,
                },
                Err(verdict) => verdict,
            },
        )
    }

    async fn observe_mic_routes(
        &self,
        state: Arc<ProofState>,
        params: CheckMicRoutesParams,
        legs: Vec<String>,
        deadline: Instant,
    ) -> Result<(ObservationEpoch, Observed), Verdict> {
        let epoch = self
            .mic_backend(Some(&params))
            .ok_or(Verdict::Unavailable)?;
        let permit = Arc::clone(&state.observer)
            .try_acquire_owned()
            .map_err(|_| Verdict::Unavailable)?;
        let registry = self.device_registry();
        let params = Arc::new(params);
        let request = Arc::clone(&params);
        let work = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            if Instant::now() >= deadline {
                return None;
            }
            let socket = match epoch.backend {
                AudioBackend::Alsa if state.alsa_ready() => None,
                AudioBackend::Alsa => return None,
                AudioBackend::Pipewire => Some(state.pipewire_socket()?),
            };
            let targets = || {
                if epoch.backend != epoch.roster {
                    return Some(
                        legs.iter()
                            .map(|leg| Target {
                                selection: leg.clone(),
                                address: Address::Direct(epoch.backend),
                            })
                            .collect(),
                    );
                }
                let guard = registry.try_lock().ok()?;
                start_targets(&request, &guard, &legs, epoch.backend)
            };
            let first = targets()?;
            let checked = observe(
                &state,
                &first,
                socket.as_deref(),
                deadline,
                request.operation.expected(),
            )?;
            (targets()? == first).then_some(checked)
        });
        let result = before_deadline(
            deadline,
            async { work.await.ok().flatten() },
            Err(Verdict::Unavailable),
        )
        .await;
        if self.mic_backend(Some(&params)) != Some(epoch) || Instant::now() >= deadline {
            return Err(Verdict::Unavailable);
        }
        result.map(|observed| (epoch, observed))
    }
}
