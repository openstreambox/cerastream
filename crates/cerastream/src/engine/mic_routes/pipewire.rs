//! The qualified Node, its parent Device and the daemon that owns both.

use std::collections::HashMap;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use gst::prelude::*;
use gstreamer as gst;
use rustix::net::{self, AddressFamily, SocketAddrUnix, SocketFlags, SocketType};
use serde_json::Value;
use tokio::time::Instant;

const MAX_DUMP: u64 = 4 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub(super) struct DeviceReport {
    pub(super) sysfs: String,
    pub(super) bus_path: String,
    pub(super) serial: String,
    pub(super) generation: u64,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Route {
    cookie: u64,
    node: (u64, u64),
    device: (u64, u64),
    name: String,
    path: String,
    profile: (u64, String),
    active: (u64, Option<u64>),
    pub(super) card: u32,
    pub(super) pcm: u32,
    pub(super) report: DeviceReport,
}

pub(super) fn service_socket() -> Option<PathBuf> {
    let remote = std::env::var("PIPEWIRE_REMOTE").unwrap_or_else(|_| "pipewire-0".into());
    let socket = if remote.starts_with('/') {
        PathBuf::from(remote)
    } else {
        if remote
            .bytes()
            .any(|b| !b.is_ascii_alphanumeric() && b != b'-' && b != b'_')
        {
            return None;
        }
        ["PIPEWIRE_RUNTIME_DIR", "XDG_RUNTIME_DIR", "USERPROFILE"]
            .iter()
            .find_map(std::env::var_os)
            .map_or_else(|| PathBuf::from("/run/pipewire"), PathBuf::from)
            .join(remote)
    };
    (socket.is_absolute() && socket.metadata().ok()?.file_type().is_socket()).then_some(socket)
}

pub(super) struct Registry {
    routes: Vec<Route>,
    clients: Vec<(String, u64)>,
}

struct Device {
    serial: u64,
    card: u32,
    report: DeviceReport,
    profile: u64,
    routes: Vec<(u64, Option<u64>)>,
}

impl Device {
    fn parse(row: &Value) -> Option<Self> {
        let parent = props(row);
        if parent["device.api"] != "alsa" || parent["device.bus"] != "usb" {
            return None;
        }
        let active = &row["info"]["params"];
        let routes = if active["Route"].is_null() {
            Vec::new()
        } else {
            active["Route"]
                .as_array()?
                .iter()
                .filter_map(|route| Some((number(&route["device"])?, number(&route["index"]))))
                .collect()
        };
        Some(Self {
            serial: number(&parent["object.serial"])?,
            card: u32::try_from(number(&parent["api.alsa.card"])?).ok()?,
            profile: number(&unique(active["Profile"].as_array()?.iter())?["index"])?,
            routes,
            report: DeviceReport {
                sysfs: parent["device.sysfs.path"].as_str()?.to_owned(),
                bus_path: parent["device.bus-path"].as_str()?.to_owned(),
                serial: parent["device.serial"].as_str()?.to_owned(),
                generation: number(&parent["device.plugged.usec"])?,
            },
        })
    }

    fn active_route(&self, profile_device: u64) -> Option<Option<u64>> {
        let mut matching = self
            .routes
            .iter()
            .filter(|(device, _)| *device == profile_device);
        match matching.next() {
            None => Some(None),
            Some((_, index)) if matching.next().is_none() => index.map(Some),
            Some(_) => None,
        }
    }
}

impl Registry {
    pub(super) fn read(root: &Path, socket: &Path, deadline: Instant) -> Option<Self> {
        #[cfg(test)]
        if root != Path::new("/") {
            let input = std::fs::File::open(root.join("pipewire.json")).ok()?;
            let bytes = read_bounded(input)?;
            return Self::parse(&bytes).filter(|_| Instant::now() < deadline);
        }
        let _root = root;
        let remaining = deadline.checked_duration_since(Instant::now())?;
        if remaining.is_zero() {
            return None;
        }
        // pw-dump uses the manager socket first. An exact absolute remote pins
        // the ordinary endpoint; the qualified service has no manager sibling.
        let mut manager = socket.as_os_str().to_owned();
        manager.push("-manager");
        if Path::new(&manager).exists() {
            return None;
        }
        let mut child = Command::new("/usr/bin/timeout")
            .args([
                "-s",
                "KILL",
                &format!("{:.6}s", remaining.as_secs_f64()),
                "/usr/bin/pw-dump",
            ])
            .env("PIPEWIRE_REMOTE", socket)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .ok()?;
        let bytes = child.stdout.take().and_then(read_bounded);
        let status = child.wait().ok()?;
        if !status.success() || Instant::now() >= deadline {
            return None;
        }
        Self::parse(&bytes?).filter(|_| Instant::now() < deadline)
    }

    fn parse(bytes: &[u8]) -> Option<Self> {
        let rows: Vec<Value> = serde_json::from_slice(bytes).ok()?;
        let mut cores = Vec::new();
        let mut devices = HashMap::new();
        let mut names = HashMap::new();
        let mut serials = HashMap::new();
        let mut nodes = Vec::new();
        let mut clients = Vec::new();
        for row in &rows {
            let fields = props(row);
            match row["type"]
                .as_str()
                .and_then(|kind| kind.strip_prefix("PipeWire:Interface:"))
            {
                Some("Core") if row["id"] == 0 => cores.push(number(&row["info"]["cookie"])),
                Some("Device") => {
                    if let Some(id) = number(&row["id"]) {
                        devices
                            .entry(id)
                            .and_modify(|device| *device = None)
                            .or_insert_with(|| Device::parse(row));
                    }
                }
                Some("Node") => {
                    let name = fields["node.name"].as_str();
                    let serial = number(&fields["object.serial"]);
                    // Even an otherwise invalid node can make a selector ambiguous.
                    if let Some(name) = name {
                        *names.entry(name).or_insert(0usize) += 1;
                    }
                    if let Some(serial) = serial {
                        *serials.entry(serial).or_insert(0usize) += 1;
                    }
                    if let Some((name, serial)) = name.zip(serial) {
                        nodes.push((name, serial, row));
                    }
                }
                Some("Client") => {
                    if let Some((name, pid)) = fields["application.name"]
                        .as_str()
                        .zip(number(&fields["pipewire.sec.pid"]))
                    {
                        clients.push((name.to_owned(), pid));
                    }
                }
                _ => {}
            }
        }
        let cookie = unique(cores.into_iter())??;
        let routes = nodes
            .into_iter()
            .filter_map(|(name, serial, node)| {
                if names.get(name) != Some(&1) || serials.get(&serial) != Some(&1) {
                    return None;
                }
                let source = props(node);
                if source["media.class"] != "Audio/Source"
                    || source["api.alsa.pcm.stream"] != "capture"
                {
                    return None;
                }
                let path = source["api.alsa.path"].as_str()?;
                let (raw_card, raw_pcm) = path.strip_prefix("hw:")?.split_once(',')?;
                let card = super::decimal(raw_card)?;
                let pcm = super::decimal(raw_pcm)?;
                let device_id = number(&source["device.id"])?;
                let device = devices.get(&device_id)?.as_ref()?;
                if device.card != card
                    || number(&source["api.alsa.pcm.card"]) != Some(u64::from(card))
                {
                    return None;
                }
                let profile_device = number(&source["card.profile.device"])?;
                Some(Route {
                    cookie,
                    node: (number(&node["id"])?, serial),
                    device: (device_id, device.serial),
                    name: name.to_owned(),
                    path: path.to_owned(),
                    profile: (
                        profile_device,
                        source["device.profile.name"].as_str()?.to_owned(),
                    ),
                    active: (device.profile, device.active_route(profile_device)?),
                    card,
                    pcm,
                    report: device.report.clone(),
                })
            })
            .collect();
        Some(Self { routes, clients })
    }

    pub(super) fn route(&self, name: &str, serial: u64) -> Option<Route> {
        self.routes
            .iter()
            .find(|route| route.name == name && route.node.1 == serial)
            .cloned()
    }

    pub(super) fn route_for(&self, selection: &str, native: &[super::Route]) -> Option<Route> {
        unique(self.routes.iter().filter(|route| {
            native.iter().any(|pcm| {
                (pcm.card, pcm.pcm) == (route.card, route.pcm)
                    && pcm.pipewire.as_ref() == Some(&route.report)
                    && (selection == route.name
                        || selection == route.node.1.to_string()
                        || selection == format!("hw:CARD={}", pcm.id)
                        || pcm.matches_alsa(selection))
            })
        }))
        .cloned()
    }

    fn owns_client(&self, name: &str) -> bool {
        unique(
            self.clients
                .iter()
                .filter(|(client, pid)| client == name && *pid == u64::from(std::process::id())),
        )
        .is_some()
    }
}

impl Route {
    pub(super) fn name(&self) -> &str {
        &self.name
    }

    pub(super) fn target(&self) -> String {
        self.node.1.to_string()
    }

    pub(super) fn is_current(&self, registry: &Registry) -> bool {
        registry.route(&self.name, self.node.1).as_ref() == Some(self)
    }

    // READY connects the client but does not negotiate or link the audio stream.
    // The private fd prevents another GStreamer source sharing that connection.
    pub(super) fn ready(
        &self,
        source: &gst::Element,
        socket: &Path,
        deadline: Instant,
    ) -> Option<()> {
        let connection = net::socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
            None,
        )
        .ok()?;
        net::connect(&connection, &SocketAddrUnix::new(socket).ok()?).ok()?;
        let nonce = super::open_nonce()?;
        let client = gst::Structure::builder("props")
            .field("application.name", &nonce)
            .build();
        use cerastream_core::graph::properties::CheckedPropertyExt;
        source
            .set_property_checked("fd", connection.as_raw_fd())
            .ok()?;
        source
            .set_property_checked("client-properties", client)
            .ok()?;
        source.add_weak_ref_notify(move || drop(connection));
        source.set_state(gst::State::Ready).ok()?;
        let left = deadline.checked_duration_since(Instant::now())?;
        let (status, state, _) = source.state(gst::ClockTime::from_mseconds(
            u64::try_from(left.as_millis()).ok()?,
        ));
        status.ok()?;
        if state != gst::State::Ready {
            return None;
        }
        let observe = || {
            let current = Registry::read(Path::new("/"), socket, deadline)?;
            (current.owns_client(&nonce) && self.is_current(&current)).then_some(())
        };
        // The client update is asynchronous. A second bounded round also covers
        // the observer reaching the registry before our READY update.
        observe().or_else(observe)
    }
}

/// All of `input` if it fits under [`MAX_DUMP`]; `None` if it is larger or
/// unreadable.
pub(in crate::engine) fn read_bounded(input: impl Read) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    input.take(MAX_DUMP + 1).read_to_end(&mut bytes).ok()?;
    (u64::try_from(bytes.len()).ok()? <= MAX_DUMP).then_some(bytes)
}

fn props(row: &Value) -> &Value {
    &row["info"]["props"]
}

fn number(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| {
        let text = value.as_str()?;
        let number: u64 = text.parse().ok()?;
        (number.to_string() == text).then_some(number)
    })
}

fn unique<T>(mut rows: impl Iterator<Item = T>) -> Option<T> {
    let row = rows.next()?;
    rows.next().is_none().then_some(row)
}
