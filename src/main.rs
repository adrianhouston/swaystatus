use chrono::{DateTime, Utc};
use chrono_tz::{Asia, Tz, UTC};
use libc::{poll, pollfd, POLLIN};
use pipewire::context::ContextRc;
use pipewire::main_loop::MainLoopRc;
use pipewire::metadata::Metadata;
use pipewire::node::Node;
use pipewire::spa::param::ParamType;
use pipewire::spa::pod::deserialize::PodDeserializer;
use pipewire::spa::pod::Value::ValueArray;
use pipewire::spa::pod::ValueArray::Float;
use serde_json::{from_str, json, Value};
use std::cell::RefCell;
use std::fs::read_to_string;
use std::io::{stdin, BufRead};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::rc::Rc;
use std::sync::mpsc::{channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::{park, sleep, spawn};
use std::time::Duration;
use udev::MonitorBuilder;
use zbus::blocking::{Connection, Proxy};

const BATTERY: &str = "BAT0";
const TIMEZONE: &[Tz] = &[UTC, Asia::Shanghai];
const BACKLIGHT: &str = "intel_backlight";

struct Battery {
    instance: String,
    energy_now: i64,
    energy_full: i64,
    power_now: i64,
    status: String,
}

impl Battery {
    fn set(&mut self) {
        let path = Path::new("/sys/class/power_supply").join(&self.instance);
        self.energy_now = read_to_string(path.join("energy_now"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        self.energy_full = read_to_string(path.join("energy_full"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        self.power_now = read_to_string(path.join("power_now"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        self.status = read_to_string(path.join("status"))
            .unwrap()
            .trim()
            .to_string();
    }
    fn get_percentage(&self) -> f64 {
        if self.energy_full == 0 {
            0.0
        } else {
            self.energy_now as f64 / self.energy_full as f64
        }
    }
    fn get_time(&self) -> f64 {
        if self.power_now == 0 {
            0.0
        } else if self.status == "Charging" {
            (self.energy_full - self.energy_now) as f64 / self.power_now as f64
        } else if self.status == "Discharging" {
            self.energy_now as f64 / self.power_now as f64
        } else {
            0.0
        }
    }
    fn get_format(&self) -> String {
        format!(
            "BATTERY {:.2} {} {:05.2}W [{}]",
            self.get_percentage(),
            DateTime::from_timestamp((self.get_time() * 3600.0) as i64, 0)
                .unwrap()
                .format("%T"),
            self.power_now as f64 / 1e6,
            match self.status.as_str() {
                "Charging" => "CHRG",
                "Discharging" => "DISC",
                "Full" => "FULL",
                "Not charging" => "IDLE",
                "Unknown" => "UNKN",
                _ => "UNKN",
            },
        )
    }
}

struct Time {
    time: DateTime<Utc>,
    timezone: Tz,
}

impl Time {
    fn set_time(&mut self) {
        self.time = Utc::now();
    }
    fn set_timezone(&mut self) {
        let index = TIMEZONE
            .iter()
            .position(|&timezone| timezone == self.timezone)
            .unwrap();
        self.timezone = TIMEZONE[(index + 1) % TIMEZONE.len()];
    }
    fn get_format(&self) -> String {
        self.time
            .with_timezone(&self.timezone)
            .format("TIME %a %F %T %Z")
            .to_string()
    }
}

struct Volume {
    instance: String,
    mute: bool,
    volumes: Vec<f32>,
}

impl Volume {
    fn set_instance(&mut self) {
        let instance = self.instance.clone();
        let (sender, receiver) = channel();

        let mainloop = MainLoopRc::new(None).unwrap();
        let context = ContextRc::new(&mainloop, None).unwrap();
        let core = context.connect_rc(None).unwrap();
        let registry = core.get_registry_rc().unwrap();

        let mainloop_weak = mainloop.downgrade();
        let registry_weak = registry.downgrade();

        let metadata = Rc::new(RefCell::new(None));
        let listener = Rc::new(RefCell::new(None));

        let metadata_clone = metadata.clone();
        let listener_clone = listener.clone();

        let _listener = registry
            .add_listener_local()
            .global(move |global| {
                if global.props.unwrap().get("metadata.name") == Some("default") {
                    let instance = instance.clone();
                    let sender = sender.clone();

                    let mainloop = mainloop_weak.upgrade().unwrap();
                    let mainloop_weak = mainloop.downgrade();

                    let registry = registry_weak.upgrade().unwrap();
                    let metadata: Metadata = registry.bind(global).unwrap();

                    let listener = metadata
                        .add_listener_local()
                        .property(move |_, key, _, value| {
                            if key.unwrap() == instance {
                                let value: Value = from_str(value.unwrap()).unwrap();
                                let name = value.get("name").unwrap();

                                let instance = name.as_str().unwrap().to_string();
                                sender.send(instance).unwrap();

                                let mainloop = mainloop_weak.upgrade().unwrap();
                                mainloop.quit();
                            }
                            0
                        })
                        .register();

                    metadata_clone.borrow_mut().replace(metadata);
                    listener_clone.borrow_mut().replace(listener);
                };
            })
            .register();

        mainloop.run();

        let instance = receiver.recv().unwrap();
        self.instance = instance;
    }
    fn get_volume(&self) -> f32 {
        if self.volumes.is_empty() {
            0.0
        } else {
            self.volumes.iter().map(|volume| volume.cbrt()).sum::<f32>() / self.volumes.len() as f32
        }
    }
    fn get_format(&self) -> String {
        let name = if self.instance.contains("sink") {
            "SINK"
        } else if self.instance.contains("source") {
            "SOURCE"
        } else {
            "VOLUME"
        };

        format!(
            "{} {:.2} [{}]",
            name,
            self.get_volume(),
            if self.mute { "M" } else { "U" },
        )
    }
    fn mute(&self) {
        let _mute = !self.mute;
    }
    fn volumes(&self, value: f32) {
        let _volumes: Vec<f32> = self
            .volumes
            .iter()
            .map(|&volume| ((volume.cbrt() + value).powi(3)).clamp(0.0, 1.0))
            .collect();
    }
}

struct Backlight {
    instance: String,
    brightness: u64,
    max_brightness: u64,
}

impl Backlight {
    fn set(&mut self) {
        let path = Path::new("/sys/class/backlight").join(&self.instance);
        self.brightness = read_to_string(path.join("brightness"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        self.max_brightness = read_to_string(path.join("max_brightness"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
    }
    fn get_percentage(&self) -> f64 {
        if self.max_brightness == 0 {
            0.0
        } else {
            self.brightness as f64 / self.max_brightness as f64
        }
    }
    fn get_format(&self) -> String {
        format!("BACKLIGHT {:.2}", self.get_percentage())
    }
    fn brightness(&self, value: f64) {
        let connection = Connection::system().unwrap();

        let proxy = Proxy::new(
            &connection,
            "org.freedesktop.login1",
            "/org/freedesktop/login1/session/auto",
            "org.freedesktop.login1.Session",
        )
        .unwrap();

        let brightness = self.brightness as f64;
        let max_brightness = self.max_brightness as f64;

        let brightness = (brightness + max_brightness * value).clamp(0.0, max_brightness) as u32;

        proxy
            .call_method("SetBrightness", &("backlight", &self.instance, brightness))
            .unwrap();
    }
}

struct Status {
    battery: Battery,
    time: Time,
    sink: Volume,
    source: Volume,
    backlight: Backlight,
}

fn main() {
    let status = Arc::new(Mutex::new(Status {
        battery: Battery {
            instance: BATTERY.to_string(),
            energy_now: 0,
            energy_full: 0,
            power_now: 0,
            status: "".to_string(),
        },
        time: Time {
            time: DateTime::UNIX_EPOCH,
            timezone: TIMEZONE[1],
        },
        sink: Volume {
            instance: "default.audio.sink".to_string(),
            mute: false,
            volumes: Vec::new(),
        },
        source: Volume {
            instance: "default.audio.source".to_string(),
            mute: false,
            volumes: Vec::new(),
        },
        backlight: Backlight {
            instance: BACKLIGHT.to_string(),
            brightness: 0,
            max_brightness: 0,
        },
    }));

    {
        let mut status = status.lock().unwrap();
        status.battery.set();
        status.time.set_time();
        status.sink.set_instance();
        status.source.set_instance();
        status.backlight.set();
    }

    let (sender, receiver) = sync_channel(1);

    println!("{}", json!({"version": 1, "click_events": true}));
    println!("[");

    {
        let status = Arc::clone(&status);

        spawn(move || loop {
            receiver.recv().unwrap();

            let status = status.lock().unwrap();
            println!(
                "{}",
                json!([
                    {
                        "full_text": status.battery.get_format(),
                        "name": "battery",
                        "instance": status.battery.instance,
                    },
                    {
                        "full_text": status.time.get_format(),
                        "name": "time",
                    },
                    {
                        "full_text": status.sink.get_format(),
                        "name": "volume",
                        "instance": status.sink.instance,
                    },
                    {
                        "full_text": status.source.get_format(),
                        "name": "volume",
                        "instance": status.source.instance,
                    },
                    {
                        "full_text": status.backlight.get_format(),
                        "name": "backlight",
                        "instance": status.backlight.instance,
                    },
                ])
            );
            println!(",");
        });
    }

    {
        let status = Arc::clone(&status);
        let sender = sender.clone();

        spawn(move || loop {
            {
                let mut status = status.lock().unwrap();
                status.battery.set();
                status.time.set_time();
            }
            let _ = sender.try_send(());

            sleep(Duration::from_millis(
                (1000 - Utc::now().timestamp_millis() % 1000) as u64,
            ));
        });
    }

    {
        let status = Arc::clone(&status);
        let sender = sender.clone();

        spawn(move || {
            let monitor = MonitorBuilder::new()
                .unwrap()
                .match_subsystem("power_supply")
                .unwrap()
                .match_subsystem("backlight")
                .unwrap()
                .listen()
                .unwrap();

            let mut fd = pollfd {
                fd: monitor.as_raw_fd(),
                events: POLLIN,
                revents: 0,
            };

            loop {
                unsafe {
                    poll(&mut fd, 1, -1);
                }

                if let Some(event) = monitor.iter().next() {
                    let device = event.device();
                    match (
                        device.subsystem().unwrap().to_str().unwrap(),
                        device.sysname().to_str().unwrap(),
                    ) {
                        ("power_supply", BATTERY) => {
                            {
                                let mut status = status.lock().unwrap();
                                status.battery.set();
                            }
                            let _ = sender.try_send(());
                        }
                        ("backlight", BACKLIGHT) => {
                            {
                                let mut status = status.lock().unwrap();
                                status.backlight.set();
                            }
                            let _ = sender.try_send(());
                        }
                        _ => {}
                    }
                }
            }
        });
    }

    {
        let status = Arc::clone(&status);
        let sender = sender.clone();

        spawn(move || {
            let mainloop = MainLoopRc::new(None).unwrap();
            let context = ContextRc::new(&mainloop, None).unwrap();
            let core = context.connect_rc(None).unwrap();
            let registry = core.get_registry_rc().unwrap();

            let registry_weak = registry.downgrade();

            let node = Rc::new(RefCell::new(Vec::new()));
            let listener = Rc::new(RefCell::new(Vec::new()));

            let node_clone = node.clone();
            let listener_clone = listener.clone();

            let _listener = registry
                .add_listener_local()
                .global(move |global| {
                    let (sink, source) = {
                        let status = status.lock().unwrap();
                        (status.sink.instance.clone(), status.source.instance.clone())
                    };
                    match global.props.unwrap().get("node.name") {
                        Some(instance) if instance == sink => {
                            let registry = registry_weak.upgrade().unwrap();
                            let node: Node = registry.bind(global).unwrap();

                            let status = Arc::clone(&status);
                            let sender = sender.clone();

                            node.subscribe_params(&[ParamType::Props]);

                            let listener = node
                                .add_listener_local()
                                .param(move |_, _, _, _, param| {
                                    for prop in param.unwrap().as_object().unwrap().props() {
                                        match prop.key().0 {
                                            pipewire::spa::sys::SPA_PROP_mute => {
                                                let mute = prop.value().get_bool().unwrap();
                                                {
                                                    let mut status = status.lock().unwrap();
                                                    status.sink.mute = mute;
                                                }
                                                let _ = sender.try_send(());
                                            }
                                            pipewire::spa::sys::SPA_PROP_channelVolumes => {
                                                if let (_, ValueArray(Float(volumes))) =
                                                    PodDeserializer::deserialize_from(
                                                        prop.value().as_bytes(),
                                                    )
                                                    .unwrap()
                                                {
                                                    {
                                                        let mut status = status.lock().unwrap();
                                                        status.sink.volumes = volumes;
                                                    }
                                                    let _ = sender.try_send(());
                                                }
                                            }
                                            _ => {}
                                        }
                                    }
                                })
                                .register();

                            node_clone.borrow_mut().push(node);
                            listener_clone.borrow_mut().push(listener);
                        }
                        Some(instance) if instance == source => {
                            let registry = registry_weak.upgrade().unwrap();
                            let node: Node = registry.bind(global).unwrap();

                            let status = Arc::clone(&status);
                            let sender = sender.clone();

                            node.subscribe_params(&[ParamType::Props]);

                            let listener = node
                                .add_listener_local()
                                .param(move |_, _, _, _, param| {
                                    for prop in param.unwrap().as_object().unwrap().props() {
                                        match prop.key().0 {
                                            pipewire::spa::sys::SPA_PROP_mute => {
                                                let mute = prop.value().get_bool().unwrap();
                                                {
                                                    let mut status = status.lock().unwrap();
                                                    status.source.mute = mute;
                                                }
                                                let _ = sender.try_send(());
                                            }
                                            pipewire::spa::sys::SPA_PROP_channelVolumes => {
                                                if let (_, ValueArray(Float(volumes))) =
                                                    PodDeserializer::deserialize_from(
                                                        prop.value().as_bytes(),
                                                    )
                                                    .unwrap()
                                                {
                                                    {
                                                        let mut status = status.lock().unwrap();
                                                        status.source.volumes = volumes;
                                                    }
                                                    let _ = sender.try_send(());
                                                }
                                            }
                                            _ => {}
                                        }
                                    }
                                })
                                .register();

                            node_clone.borrow_mut().push(node);
                            listener_clone.borrow_mut().push(listener);
                        }
                        _ => {}
                    }
                })
                .register();

            mainloop.run();
        });
    }

    {
        let status = Arc::clone(&status);
        let sender = sender.clone();

        spawn(move || {
            let mut lines = stdin().lock().lines();
            lines.next();
            for line in lines {
                let event: Value = from_str(line.unwrap().trim_start_matches(',')).unwrap();
                match event.get("name").unwrap().as_str().unwrap() {
                    "time" => match event.get("button").unwrap().as_i64().unwrap() {
                        1 => {
                            {
                                let mut status = status.lock().unwrap();
                                status.time.set_timezone();
                            }
                            let _ = sender.try_send(());
                        }
                        _ => {}
                    },
                    "volume" => match event.get("button").unwrap().as_i64().unwrap() {
                        3 => {
                            let (sink, source) = {
                                let status = status.lock().unwrap();
                                (status.sink.instance.clone(), status.source.instance.clone())
                            };
                            match event.get("instance").unwrap().as_str().unwrap() {
                                instance if instance == sink => {
                                    let status = status.lock().unwrap();
                                    status.sink.mute();
                                }
                                instance if instance == source => {
                                    let status = status.lock().unwrap();
                                    status.source.mute();
                                }
                                _ => {}
                            }
                        }
                        4 => {
                            let (sink, source) = {
                                let status = status.lock().unwrap();
                                (status.sink.instance.clone(), status.source.instance.clone())
                            };
                            match event.get("instance").unwrap().as_str().unwrap() {
                                instance if instance == sink => {
                                    let status = status.lock().unwrap();
                                    status.sink.volumes(0.01);
                                }
                                instance if instance == source => {
                                    let status = status.lock().unwrap();
                                    status.source.volumes(0.01);
                                }
                                _ => {}
                            }
                        }
                        5 => {
                            let (sink, source) = {
                                let status = status.lock().unwrap();
                                (status.sink.instance.clone(), status.source.instance.clone())
                            };
                            match event.get("instance").unwrap().as_str().unwrap() {
                                instance if instance == sink => {
                                    let status = status.lock().unwrap();
                                    status.sink.volumes(-0.01);
                                }
                                instance if instance == source => {
                                    let status = status.lock().unwrap();
                                    status.source.volumes(-0.01);
                                }
                                _ => {}
                            }
                        }
                        _ => {}
                    },
                    "backlight" => match event.get("button").unwrap().as_i64().unwrap() {
                        4 => {
                            let status = status.lock().unwrap();
                            status.backlight.brightness(0.01);
                        }
                        5 => {
                            let status = status.lock().unwrap();
                            status.backlight.brightness(-0.01);
                        }
                        _ => {}
                    },
                    _ => {}
                }
            }
        });
    }

    loop {
        park();
    }
}
