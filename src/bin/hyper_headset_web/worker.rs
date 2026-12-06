//! The single background thread that owns the headset.
//!
//! HTTP handlers never touch the device: they read the latest [`Status`] snapshot
//! and send validated [`Settings`] over a channel. The loop mirrors the tray's
//! (reconnect, periodic active refresh, passive listening, EQ session handling).

use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyper_headset::devices::{
    connect_compatible_device, DeviceEvent, DeviceProperties, Headset, ListenOutcome,
    RESPONSE_DELAY,
};
use hyper_headset::eq::{presets, session::EqSession, EQ_FREQUENCIES, NUM_BANDS};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

/// Valid automatic shutdown delays in minutes (same list as the tray menu). 0 disables it.
pub const AUTO_OFF_OPTIONS: [u8; 8] = [0, 5, 10, 15, 20, 30, 40, 60];
/// Suggested side tone volume steps (same list as the tray menu).
pub const SIDETONE_VOLUME_STEPS: [u8; 11] = [0, 25, 50, 75, 100, 125, 150, 175, 200, 225, 250];

const LISTEN_INTERVAL: Duration = Duration::from_millis(100);

// ---------------------------------------------------------------------------
// Settings (request body)
// ---------------------------------------------------------------------------

/// Partial settings update. Unknown fields are rejected.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub mute: Option<bool>,
    pub sidetone: Option<bool>,
    pub sidetone_volume: Option<u8>,
    pub surround_sound: Option<bool>,
    pub voice_prompt: Option<bool>,
    pub playback_muted: Option<bool>,
    pub noise_gate: Option<bool>,
    pub auto_off_minutes: Option<u8>,
    pub eq_preset: Option<String>,
    /// Ten gains in dB (-12..=12), one per band.
    pub eq_bands: Option<Vec<f32>>,
}

impl Settings {
    pub fn is_empty(&self) -> bool {
        self.mute.is_none()
            && self.sidetone.is_none()
            && self.sidetone_volume.is_none()
            && self.surround_sound.is_none()
            && self.voice_prompt.is_none()
            && self.playback_muted.is_none()
            && self.noise_gate.is_none()
            && self.auto_off_minutes.is_none()
            && self.eq_preset.is_none()
            && self.eq_bands.is_none()
    }

    /// Value checks that need no device. Returns a message for the 400 response.
    pub fn validate_values(&self) -> Result<(), String> {
        if let Some(m) = self.auto_off_minutes {
            if !AUTO_OFF_OPTIONS.contains(&m) {
                return Err(format!(
                    "auto_off_minutes must be one of {AUTO_OFF_OPTIONS:?} (0 disables)"
                ));
            }
        }
        if self.eq_preset.is_some() && self.eq_bands.is_some() {
            return Err("Send either eq_preset or eq_bands, not both".into());
        }
        if let Some(name) = &self.eq_preset {
            if !presets::all_presets().iter().any(|p| &p.name == name) {
                return Err(format!("Unknown EQ preset '{name}'"));
            }
        }
        if let Some(bands) = &self.eq_bands {
            if bands.len() != NUM_BANDS {
                return Err(format!("eq_bands needs exactly {NUM_BANDS} values"));
            }
            if bands
                .iter()
                .any(|b| !b.is_finite() || !(-12.0..=12.0).contains(b))
            {
                return Err("eq_bands values must be between -12.0 and 12.0 dB".into());
            }
        }
        Ok(())
    }

    /// The (name, writable) requirement for each requested setting, used to reject
    /// settings the connected headset cannot change.
    pub fn requested(&self) -> Vec<&'static str> {
        let mut v = Vec::new();
        let mut add = |present: bool, name: &'static str| {
            if present {
                v.push(name)
            }
        };
        add(self.mute.is_some(), "mute");
        add(self.sidetone.is_some(), "sidetone");
        add(self.sidetone_volume.is_some(), "sidetone_volume");
        add(self.surround_sound.is_some(), "surround_sound");
        add(self.voice_prompt.is_some(), "voice_prompt");
        add(self.playback_muted.is_some(), "playback_muted");
        add(self.noise_gate.is_some(), "noise_gate");
        add(self.auto_off_minutes.is_some(), "auto_off_minutes");
        add(self.eq_preset.is_some(), "eq_preset");
        add(self.eq_bands.is_some(), "eq_bands");
        v
    }
}

// ---------------------------------------------------------------------------
// Status snapshot (response body)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Capability {
    pub readable: bool,
    pub writable: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Capabilities {
    pub battery: Capability,
    pub charging: Capability,
    pub mic_connected: Capability,
    pub mute: Capability,
    pub sidetone: Capability,
    pub sidetone_volume: Capability,
    pub surround_sound: Capability,
    pub voice_prompt: Capability,
    pub playback_muted: Capability,
    pub noise_gate: Capability,
    pub auto_off_minutes: Capability,
    pub eq_preset: Capability,
    pub eq_bands: Capability,
}

impl Capabilities {
    pub fn writable(&self, name: &str) -> Option<bool> {
        Some(match name {
            "mute" => self.mute.writable,
            "sidetone" => self.sidetone.writable,
            "sidetone_volume" => self.sidetone_volume.writable,
            "surround_sound" => self.surround_sound.writable,
            "voice_prompt" => self.voice_prompt.writable,
            "playback_muted" => self.playback_muted.writable,
            "noise_gate" => self.noise_gate.writable,
            "auto_off_minutes" => self.auto_off_minutes.writable,
            "eq_preset" => self.eq_preset.writable,
            "eq_bands" => self.eq_bands.writable,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EqPresetInfo {
    pub name: String,
    pub bands: [f32; NUM_BANDS],
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct EqStatus {
    pub frequencies: Vec<u32>,
    pub presets: Vec<EqPresetInfo>,
    pub active_preset: Option<String>,
    pub synced: Option<bool>,
    /// Bands last written through `eq_bands` since the last preset (not readable from firmware).
    pub custom_bands: Option<Vec<f32>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Status {
    /// A headset (dongle or Bluetooth) was found and is not reported as disconnected.
    pub connected: bool,
    /// A dongle or Bluetooth device was found at all.
    pub headset_found: bool,
    /// Raw link state reported by the device (None until it answers).
    pub wireless_connected: Option<bool>,
    pub device_name: Option<String>,
    /// "usb", "bluetooth", or null when nothing was found.
    pub transport: Option<&'static str>,
    /// True when no setting can be changed over the current transport.
    pub read_only: bool,
    pub read_only_reason: Option<&'static str>,
    pub battery_level: Option<u8>,
    pub charging: Option<String>,
    pub charging_active: Option<bool>,
    pub muted: Option<bool>,
    pub mic_connected: Option<bool>,
    pub auto_off_minutes: Option<u32>,
    pub sidetone: Option<bool>,
    pub sidetone_volume: Option<u8>,
    pub surround_sound: Option<bool>,
    pub voice_prompt: Option<bool>,
    pub playback_muted: Option<bool>,
    pub noise_gate: Option<bool>,
    pub pairing_info: Option<u8>,
    pub product_color: Option<String>,
    pub eq: EqStatus,
    pub capabilities: Capabilities,
    pub auto_off_options: Vec<u8>,
    pub sidetone_volume_steps: Vec<u8>,
    pub updated_at_ms: u64,
    pub last_error: Option<String>,
    /// The dongle reports the headset as connected, but a full query cycle got no reply
    /// beyond that, so every other field stays null. Settings can still be written; their
    /// state just can't be read back.
    pub replies_missing: bool,
    /// Explanation (and fix, if known) for `replies_missing`.
    pub replies_missing_hint: Option<String>,
}

impl Status {
    pub fn disconnected() -> Self {
        Status {
            connected: false,
            headset_found: false,
            wireless_connected: None,
            device_name: None,
            transport: None,
            read_only: true,
            read_only_reason: None,
            battery_level: None,
            charging: None,
            charging_active: None,
            muted: None,
            mic_connected: None,
            auto_off_minutes: None,
            sidetone: None,
            sidetone_volume: None,
            surround_sound: None,
            voice_prompt: None,
            playback_muted: None,
            noise_gate: None,
            pairing_info: None,
            product_color: None,
            eq: EqStatus::default(),
            capabilities: Capabilities::default(),
            auto_off_options: AUTO_OFF_OPTIONS.to_vec(),
            sidetone_volume_steps: SIDETONE_VOLUME_STEPS.to_vec(),
            updated_at_ms: now_ms(),
            last_error: None,
            replies_missing: false,
            replies_missing_hint: None,
        }
    }

    fn from_headset(
        headset: &Headset,
        custom_bands: Option<&[f32]>,
        last_error: Option<String>,
    ) -> Self {
        let props = headset.device_properties();
        let usb = matches!(headset, Headset::Hid(_));
        let cap = |readable: bool, can_set: bool| Capability {
            readable,
            // Bluetooth is read-only: nothing is writable regardless of the flags.
            writable: usb && can_set,
        };
        let capabilities = Capabilities {
            battery: cap(props.battery_level.is_some(), false),
            charging: cap(props.charging.is_some(), false),
            mic_connected: cap(props.mic_connected.is_some(), false),
            mute: cap(props.muted.is_some(), props.can_set_mute),
            sidetone: cap(props.side_tone_on.is_some(), props.can_set_side_tone),
            sidetone_volume: cap(
                props.side_tone_volume.is_some(),
                props.can_set_side_tone_volume,
            ),
            surround_sound: cap(props.surround_sound.is_some(), props.can_set_surround_sound),
            voice_prompt: cap(props.voice_prompt_on.is_some(), props.can_set_voice_prompt),
            playback_muted: cap(props.silent.is_some(), props.can_set_silent_mode),
            noise_gate: cap(props.noise_gate_active.is_some(), props.can_set_noise_gate),
            auto_off_minutes: cap(
                props.automatic_shutdown_after.is_some(),
                props.can_set_automatic_shutdown,
            ),
            eq_preset: cap(props.active_eq_preset.is_some(), props.can_set_equalizer),
            eq_bands: cap(false, props.can_set_equalizer),
        };
        let replies_missing = props.connected == Some(true) && headset_replies_missing(headset);
        let eq = if usb && props.can_set_equalizer {
            eq_status(&props, custom_bands)
        } else {
            EqStatus::default()
        };
        Status {
            connected: props.connected != Some(false),
            headset_found: true,
            wireless_connected: props.connected,
            device_name: props.device_name.clone(),
            transport: Some(if usb { "usb" } else { "bluetooth" }),
            read_only: !usb,
            read_only_reason: (!usb)
                .then_some("Read-only over Bluetooth — use the USB dongle to change settings"),
            battery_level: props.battery_level,
            charging: props.charging.map(|c| c.to_string()),
            charging_active: props
                .charging
                .map(|c| c == hyper_headset::devices::ChargingStatus::Charging),
            muted: props.muted,
            mic_connected: props.mic_connected,
            auto_off_minutes: props
                .automatic_shutdown_after
                .map(|d| (d.as_secs() / 60) as u32),
            sidetone: props.side_tone_on,
            sidetone_volume: props.side_tone_volume,
            surround_sound: props.surround_sound,
            voice_prompt: props.voice_prompt_on,
            playback_muted: props.silent,
            noise_gate: props.noise_gate_active,
            pairing_info: props.pairing_info,
            product_color: props.product_color.map(|c| c.to_string()),
            eq,
            capabilities,
            auto_off_options: AUTO_OFF_OPTIONS.to_vec(),
            sidetone_volume_steps: SIDETONE_VOLUME_STEPS.to_vec(),
            updated_at_ms: now_ms(),
            last_error,
            replies_missing,
            replies_missing_hint: replies_missing
                .then(|| replies_missing_hint(props.vendor_id, props.product_id)),
        }
    }
}

/// Whether a full active refresh has run on this USB connection without any reply
/// beyond the dongle's own connected-status answer.
fn headset_replies_missing(headset: &Headset) -> bool {
    match headset {
        Headset::Hid(device) => {
            let state = device.get_device_state();
            no_replies_observed(
                state.active_refresh_attempted,
                state.non_connected_query_ever_answered,
            )
        }
        #[allow(unreachable_patterns)]
        _ => false,
    }
}

fn no_replies_observed(
    active_refresh_attempted: bool,
    non_connected_query_ever_answered: bool,
) -> bool {
    active_refresh_attempted && !non_connected_query_ever_answered
}

/// Cloud III S Wireless dongles (03f0:02cc, 03f0:06be).
const CLOUD_III_S_IDS: [(u16, u16); 2] = [(0x03f0, 0x02cc), (0x03f0, 0x06be)];

fn replies_missing_hint(vendor_id: u16, product_id: u16) -> String {
    let base = "The dongle says the headset is connected, but the headset's replies are not \
                reaching this computer, so battery, mute, side tone and the other settings \
                can't be read. Changes are still sent to the headset; they just can't be \
                confirmed.";
    if CLOUD_III_S_IDS.contains(&(vendor_id, product_id)) {
        format!(
            "{base} This is a known Cloud III S dongle firmware issue on Linux (upstream \
             issue #36): the dongle stops forwarding replies when Linux first asks it for a \
             short configuration descriptor. Fix (kernel 7.2 or newer): run `echo \
             {vendor_id:04x}:{product_id:04x}:r | sudo tee /sys/module/usbcore/parameters/quirks`, \
             then unplug the dongle, wait about 5 s and plug it back in. To keep it after a \
             reboot, add `usbcore.quirks={vendor_id:04x}:{product_id:04x}:r` to the kernel \
             command line."
        )
    } else {
        base.to_string()
    }
}

fn eq_status(props: &DeviceProperties, custom_bands: Option<&[f32]>) -> EqStatus {
    EqStatus {
        frequencies: EQ_FREQUENCIES.iter().map(|f| f.0).collect(),
        presets: presets::all_presets()
            .into_iter()
            .map(|p| EqPresetInfo {
                name: p.name,
                bands: p.bands,
            })
            .collect(),
        active_preset: props.active_eq_preset.clone(),
        synced: props.eq_synced,
        custom_bands: custom_bands.map(|b| b.to_vec()),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Worker thread
// ---------------------------------------------------------------------------

pub type Shared = Arc<Mutex<Status>>;

pub struct Command {
    pub settings: Settings,
    pub reply: oneshot::Sender<Result<(), String>>,
}

pub fn spawn(refresh_interval: Duration, shared: Shared, rx: Receiver<Command>) {
    std::thread::spawn(move || run(refresh_interval, shared, rx));
}

fn publish(shared: &Shared, status: Status) {
    if let Ok(mut guard) = shared.lock() {
        *guard = status;
    }
}

fn run(refresh_interval: Duration, shared: Shared, rx: Receiver<Command>) {
    let mut eq = EqSession::new();
    loop {
        // (Re-)connect.
        let mut device = loop {
            match connect_compatible_device() {
                Ok(d) => break d,
                Err(e) => {
                    publish(&shared, Status::disconnected());
                    eprintln!("Connecting failed with error: {e}");
                }
            }
            // Wait a second, but answer commands instead of letting them pile up.
            let deadline = Instant::now() + Duration::from_secs(1);
            while let Some(wait) = deadline.checked_duration_since(Instant::now()) {
                match rx.recv_timeout(wait) {
                    Ok(cmd) => {
                        let _ = cmd.reply.send(Err("No headset connected".into()));
                    }
                    Err(RecvTimeoutError::Timeout) => break,
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
        };

        if let Some(eq) = eq.as_mut() {
            if let Some(dev) = device.hid_mut() {
                eq.bind_device(&mut **dev);
            }
        }

        let mut custom_bands: Option<Vec<f32>> = None;
        let mut last_error: Option<String> = None;
        let mut run_counter = 0u64;
        let mut active_refresh_due = false;
        'tick: loop {
            let active = active_refresh_due || run_counter.is_multiple_of(30);
            active_refresh_due = false;
            let refreshed = if active {
                device.active_refresh_state()
            } else {
                device.passive_refresh_state()
            };
            if let Err(error) = refreshed {
                eprintln!("{error}");
                publish(&shared, Status::disconnected());
                break 'tick;
            }

            publish(
                &shared,
                Status::from_headset(&device, custom_bands.as_deref(), last_error.clone()),
            );

            // Wait for commands, listening for reports the headset sends on its own.
            let first = match wait_for_command(&mut device, &rx, refresh_interval, &shared) {
                Ok(Waited::Command(c)) => Some(c),
                Ok(Waited::TimedOut) => None,
                Ok(Waited::HeadsetConnected) => {
                    active_refresh_due = true;
                    None
                }
                Ok(Waited::ChannelClosed) => return,
                Err(error) => {
                    eprintln!("{error}");
                    publish(&shared, Status::disconnected());
                    break 'tick;
                }
            };

            for cmd in first.into_iter().chain(rx.try_iter().collect::<Vec<_>>()) {
                let result = apply_settings(&mut device, cmd.settings, &mut custom_bands);
                last_error = result.as_ref().err().cloned();
                // Read the result back, unless this connection has shown it gets no
                // replies: then a refresh only delays the response by several seconds.
                if !headset_replies_missing(&device) {
                    std::thread::sleep(RESPONSE_DELAY);
                    let _ = device.active_refresh_state();
                }
                publish(
                    &shared,
                    Status::from_headset(&device, custom_bands.as_deref(), last_error.clone()),
                );
                // Reply only now, so the HTTP response carries the state read back after
                // the write rather than the state from before it.
                let _ = cmd.reply.send(result);
            }

            if let Some(eq) = eq.as_mut() {
                if let Some(dev) = device.hid_mut() {
                    eq.load_if_config_changed(&mut **dev);
                    eq.sync_if_reconnected(&mut **dev);
                }
            }

            run_counter += 1;
        }
    }
}

enum Waited {
    Command(Command),
    TimedOut,
    HeadsetConnected,
    ChannelClosed,
}

fn wait_for_command(
    device: &mut Headset,
    rx: &Receiver<Command>,
    timeout: Duration,
    shared: &Shared,
) -> Result<Waited, hyper_headset::devices::DeviceError> {
    if !device.allow_passive_refresh() {
        return Ok(match rx.recv_timeout(timeout) {
            Ok(c) => Waited::Command(c),
            Err(RecvTimeoutError::Timeout) => Waited::TimedOut,
            Err(RecvTimeoutError::Disconnected) => Waited::ChannelClosed,
        });
    }
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(c) = rx.try_recv() {
            return Ok(Waited::Command(c));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(Waited::TimedOut);
        }
        let outcome = device.listen(remaining.min(LISTEN_INTERVAL))?;
        if outcome != ListenOutcome::Nothing {
            // Headset reported a change itself (e.g. the mute button): publish it now.
            let (error, bands) = shared
                .lock()
                .map(|s| (s.last_error.clone(), s.eq.custom_bands.clone()))
                .unwrap_or_default();
            publish(
                shared,
                Status::from_headset(device, bands.as_deref(), error),
            );
        }
        if outcome == ListenOutcome::Connected {
            return Ok(Waited::HeadsetConnected);
        }
    }
}

/// Applies a validated settings update to the device. Every setting goes through
/// `Headset::try_apply` (or the same EQ band write the CLI uses), which refuses
/// anything the device or transport cannot do.
fn apply_settings(
    device: &mut Headset,
    s: Settings,
    custom_bands: &mut Option<Vec<f32>>,
) -> Result<(), String> {
    let mut events = Vec::new();
    if let Some(v) = s.auto_off_minutes {
        events.push(DeviceEvent::AutomaticShutdownAfter(Duration::from_secs(
            v as u64 * 60,
        )));
    }
    if let Some(v) = s.mute {
        events.push(DeviceEvent::Muted(v));
    }
    if let Some(v) = s.sidetone {
        events.push(DeviceEvent::SideToneOn(v));
    }
    if let Some(v) = s.sidetone_volume {
        events.push(DeviceEvent::SideToneVolume(v));
    }
    if let Some(v) = s.voice_prompt {
        events.push(DeviceEvent::VoicePrompt(v));
    }
    if let Some(v) = s.surround_sound {
        events.push(DeviceEvent::SurroundSound(v));
    }
    if let Some(v) = s.playback_muted {
        events.push(DeviceEvent::Silent(v));
    }
    if let Some(v) = s.noise_gate {
        events.push(DeviceEvent::NoiseGateActive(v));
    }
    for event in events {
        device.try_apply(event)?;
        std::thread::sleep(RESPONSE_DELAY);
    }
    if let Some(name) = s.eq_preset {
        device.try_apply(DeviceEvent::EqualizerPreset(name))?;
        *custom_bands = None;
    }
    if let Some(bands) = s.eq_bands {
        let dev = device
            .hid_mut()
            .ok_or("Equalizer control is not supported over Bluetooth")?;
        let pairs: Vec<(u8, f32)> = bands
            .iter()
            .enumerate()
            .map(|(i, &d)| (i as u8, d))
            .collect();
        let packets = dev
            .set_equalizer_bands_packets(&pairs)
            .ok_or("Equalizer control is not supported on this device")?;
        for packet in packets {
            dev.prepare_write();
            dev.write_hid_report(&packet)
                .map_err(|e| format!("Failed to set equalizer: {e:?}"))?;
            std::thread::sleep(Duration::from_millis(3));
        }
        *custom_bands = Some(bands);
    }
    Ok(())
}

pub fn channel() -> (Sender<Command>, Receiver<Command>) {
    std::sync::mpsc::channel()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> Result<Settings, serde_json::Error> {
        serde_json::from_str(json)
    }

    #[test]
    fn rejects_unknown_fields() {
        assert!(parse(r#"{"volume": 3}"#).is_err());
    }

    #[test]
    fn validates_values() {
        assert!(parse(r#"{"auto_off_minutes": 7}"#)
            .unwrap()
            .validate_values()
            .is_err());
        assert!(parse(r#"{"auto_off_minutes": 30}"#)
            .unwrap()
            .validate_values()
            .is_ok());
        assert!(parse(r#"{"eq_bands": [0,0,0]}"#)
            .unwrap()
            .validate_values()
            .is_err());
        assert!(parse(r#"{"eq_bands": [0,0,0,0,0,0,0,0,0,13]}"#)
            .unwrap()
            .validate_values()
            .is_err());
        assert!(parse(r#"{"eq_preset": "no such preset"}"#)
            .unwrap()
            .validate_values()
            .is_err());
        assert!(parse(r#"{}"#).unwrap().is_empty());
    }

    #[test]
    fn unknown_values_serialize_as_null_not_false() {
        let json = serde_json::to_value(Status::disconnected()).unwrap();
        for key in [
            "sidetone",
            "muted",
            "mic_connected",
            "battery_level",
            "voice_prompt",
        ] {
            assert!(json[key].is_null(), "{key} should be null when unknown");
        }
        assert_eq!(json["replies_missing"], false);
    }

    #[test]
    fn replies_missing_only_after_a_full_refresh_without_answers() {
        assert!(
            !no_replies_observed(false, false),
            "no refresh yet: no verdict"
        );
        assert!(no_replies_observed(true, false));
        assert!(!no_replies_observed(true, true));
    }

    #[test]
    fn replies_missing_hint_names_the_quirk_for_cloud_iii_s() {
        let hint = replies_missing_hint(0x03f0, 0x02cc);
        assert!(hint.contains("echo 03f0:02cc:r | sudo tee /sys/module/usbcore/parameters/quirks"));
        assert!(replies_missing_hint(0x03f0, 0x06be).contains("03f0:06be:r"));
        assert!(!replies_missing_hint(0x0951, 0x1718).contains("quirks"));
    }

    #[test]
    fn disconnected_status_has_nothing_writable() {
        let c = Status::disconnected().capabilities;
        assert_eq!(c.writable("mute"), Some(false));
        assert_eq!(c.writable("bogus"), None);
    }
}
