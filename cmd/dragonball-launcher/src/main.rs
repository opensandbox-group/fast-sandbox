use std::{
    collections::HashMap,
    env,
    fs::File,
    io::{self, Write},
    os::{fd::AsRawFd, unix::net::UnixListener},
    path::PathBuf,
    sync::{Arc, Mutex, RwLock},
    thread,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use crossbeam_channel::{Receiver, Sender, unbounded};
use dragonball::{
    Vmm,
    api::v1::{
        Backend, BlockDeviceConfigInfo, BootSourceConfig, InstanceInfo, InstanceState,
        NetworkInterfaceConfig, VirtioConfig, VmmAction, VmmRequest, VmmResponse, VmmService,
    },
    vm::VmConfigInfo,
};
use serde::Serialize;
use vmm_sys_util::eventfd::EventFd;

const VERSION: &str = "dragonball-launcher/1 kata/3.31.0 cec98e0d976bbf4cae016298ffea269f57294264";

#[derive(Serialize)]
struct Status<'a> {
    token: &'a str,
    pid: u32,
    state: &'static str,
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args == ["--version"] {
        println!("{VERSION}");
        return Ok(());
    }
    let [
        token,
        socket,
        netns,
        tap,
        kernel,
        disk,
        cpus,
        memory,
        guest_ip,
    ] = args.as_slice()
    else {
        bail!(
            "usage: dragonball-launcher TOKEN SOCKET NETNS TAP KERNEL DISK VCPUS MEMORY_MIB IP_CONFIG"
        );
    };

    let netns = File::open(netns).context("open allocated network namespace")?;
    // Find Dragonball's TAP and start all VMM threads in the slot namespace.
    if unsafe { libc::setns(netns.as_raw_fd(), libc::CLONE_NEWNET) } != 0 {
        return Err(io::Error::last_os_error()).context("enter allocated network namespace");
    }
    let tap_name = std::ffi::CString::new(tap.as_str())?;
    if unsafe { libc::if_nametoindex(tap_name.as_ptr()) } == 0 {
        return Err(io::Error::last_os_error()).context("find the allocated TAP");
    }
    // The caller puts the socket in a 0700 attempt directory.
    let listener = UnixListener::bind(socket).context("bind private status socket")?;
    listener.set_nonblocking(true)?;

    let info = Arc::new(RwLock::new(InstanceInfo::new(
        token.clone(),
        VERSION.to_owned(),
        None,
    )));
    let event = EventFd::new(libc::EFD_NONBLOCK | libc::EFD_CLOEXEC)?;
    let vmm = Vmm::new(info.clone(), event.try_clone()?, HashMap::new(), None)
        .context("initialize Dragonball/KVM")?;
    let (request_tx, requests) = unbounded();
    let (responses, response_rx) = unbounded();
    let thread_info = info.clone();
    let worker = thread::Builder::new()
        .name("dragonball-vmm".into())
        .spawn(move || {
            thread_info.write().unwrap().master_tid = unsafe { libc::gettid() } as u32;
            Vmm::run_vmm_event_loop(
                Arc::new(Mutex::new(vmm)),
                VmmService::new(requests, responses),
            )
        })?;

    let cpus: u8 = cpus.parse().context("parse vCPU count")?;
    let mut machine = VmConfigInfo {
        vcpu_count: cpus,
        max_vcpu_count: cpus,
        mem_size_mib: memory.parse().context("parse VM memory")?,
        // Dragonball's stdio console attempts to put stdin into raw TTY mode.
        serial_path: Some(
            PathBuf::from(socket)
                .with_file_name("tty.sock")
                .to_string_lossy()
                .into_owned(),
        ),
        ..VmConfigInfo::default()
    };
    machine.cpu_topology.cores_per_die = cpus;
    let setup = [
        VmmAction::SetVmConfiguration(machine),
        VmmAction::ConfigureBootSource(BootSourceConfig {
            kernel_path: kernel.clone(),
            boot_args: Some(format!(
                "reboot=k panic=1 pci=off console=ttyS0 root=/dev/vda rootfstype=ext4 rw init=/init net.ifnames=0 ip={guest_ip}"
            )),
            ..BootSourceConfig::default()
        }),
        VmmAction::InsertBlockDevice(BlockDeviceConfigInfo {
            drive_id: "rootfs".into(),
            path_on_host: PathBuf::from(disk),
            is_root_device: true,
            is_direct: false,
            ..BlockDeviceConfigInfo::default()
        }),
        VmmAction::InsertNetworkDevice(NetworkInterfaceConfig {
            backend: Backend::Virtio(VirtioConfig {
                iface_id: "eth0".into(),
                host_dev_name: tap.clone(),
                ..VirtioConfig::default()
            }),
            ..NetworkInterfaceConfig::default()
        }),
        VmmAction::StartMicroVm,
    ];

    let control = thread::Builder::new()
        .name("dragonball-status".into())
        .spawn(move || -> io::Result<()> {
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let (state, pid, id) = {
                            let snapshot = info.read().unwrap();
                            let state = match snapshot.state {
                                InstanceState::Running => "Running",
                                InstanceState::Uninitialized | InstanceState::Starting => {
                                    "Starting"
                                }
                                _ => "Unknown",
                            };
                            (state, snapshot.pid, snapshot.id.clone())
                        };
                        let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
                        let _ = serde_json::to_writer(
                            &mut stream,
                            &Status {
                                token: &id,
                                pid,
                                state,
                            },
                        );
                        let _ = stream.write_all(b"\n");
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
            }
        })?;

    for action in setup {
        apply(&event, &request_tx, &response_rx, action)?;
    }
    ensure!(!control.is_finished(), "status socket stopped serving");
    let exit = worker
        .join()
        .map_err(|_| anyhow::anyhow!("Dragonball VMM thread panicked"))?;
    ensure!(exit == 0, "Dragonball VMM exited with status {exit}");
    Ok(())
}

fn apply(
    event: &EventFd,
    requests: &Sender<VmmRequest>,
    responses: &Receiver<VmmResponse>,
    action: VmmAction,
) -> Result<()> {
    let operation = format!("{action:?}");
    requests
        .send(Box::new(action))
        .context("send VMM request")?;
    event.write(1).context("notify VMM")?;
    (*responses
        .recv_timeout(Duration::from_secs(20))
        .context("wait for VMM response")?)
    .with_context(|| operation)?;
    Ok(())
}
