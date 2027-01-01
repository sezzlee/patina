//! Each Bash tree has its own reaper. The runner is the fallback reaper if one dies.
use rustix::{
    io::Errno,
    process::{self, Pid, Signal, WaitOptions},
};
use std::{
    io,
    os::unix::process::{CommandExt, ExitStatusExt},
    process::{Command, ExitStatus, Stdio},
    thread,
    time::Instant,
};

use crate::child::PROCESS_POLL_INTERVAL;

/// Private runner mode. Only the supervisor sees the duplex control socket on stdin.
pub fn run() -> io::Result<()> {
    process::setsid()?;
    process::set_child_subreaper(Some(Pid::INIT))?;
    process::set_dumpable_behavior(process::DumpableBehavior::NotDumpable)?;
    let control = io::stdin();
    rustix::io::ioctl_fionbio(&control, true)?;
    let Ok(mut leader) = Command::new("/usr/bin/setpriv")
        .args(std::env::args_os().skip(2))
        .stdin(Stdio::null())
        .process_group(0)
        .spawn()
    else {
        rustix::io::write(&control, &[0])?;
        return Ok(());
    };
    let group = i32::try_from(leader.id())
        .ok()
        .and_then(Pid::from_raw)
        .ok_or(io::ErrorKind::InvalidData)?;
    let mut stopping = false;
    let connected = rustix::io::write(&control, &[1]).is_ok();
    let status = loop {
        let mut byte = [0];
        match rustix::io::read(&control, &mut byte) {
            Ok(0) | Err(_) if !connected => break None,
            Err(Errno::AGAIN | Errno::INTR) => {}
            Ok(1) => {
                // Leave the group leader unreaped until the runner ends the grace period.
                let _ = process::kill_process_group(group, Signal::TERM);
                stopping = true;
            }
            _ => break None,
        }
        if !stopping && let Some(status) = reap_until(group)? {
            break Some(status);
        }
        thread::sleep(PROCESS_POLL_INTERVAL);
    };
    let status = if let Some(status) = status {
        status
    } else {
        let _ = process::kill_process_group(group, Signal::KILL);
        // The leader may have moved itself into another group.
        let _ = leader.kill();
        leader.wait()?
    };
    // The first byte marks leader exit. Only a clean supervisor exit confirms reaping.
    let _ = rustix::io::write(&control, &[1]);
    reap(None)?;
    let _ = rustix::io::write(&control, &status.into_raw().to_be_bytes());
    Ok(())
}

/// Collects exited children, so a long job does not fill the box with zombies.
/// Returns the leader's status once it has exited.
fn reap_until(leader: Pid) -> io::Result<Option<ExitStatus>> {
    loop {
        match process::wait(WaitOptions::NOHANG) {
            Ok(Some((pid, status))) if pid == leader => {
                return Ok(Some(ExitStatus::from_raw(status.as_raw())));
            }
            Ok(Some(_)) | Err(Errno::INTR) => {}
            Ok(None) => return Ok(None),
            Err(error) => return Err(error.into()),
        }
    }
}

pub(crate) fn reap(deadline: Option<Instant>) -> io::Result<()> {
    loop {
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        match process::wait(WaitOptions::NOHANG) {
            Err(Errno::CHILD) => return Ok(()),
            Ok(Some(_)) | Err(Errno::INTR) => (),
            Ok(None) => {
                kill_children()?;
                thread::sleep(PROCESS_POLL_INTERVAL);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// Kills only direct children: each death hands its own children to the runner for the next pass.
fn kill_children() -> std::io::Result<()> {
    let runner = std::process::id().to_string();
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok())
            .and_then(Pid::from_raw)
        else {
            continue;
        };
        let Ok(stat) = std::fs::read(entry.path().join("stat")) else {
            continue;
        };
        if parent(&stat) == Some(runner.as_bytes()) {
            // The reaper has not reaped this child, so its ID cannot be recycled.
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
        }
    }
    Ok(())
}

fn parent(stat: &[u8]) -> Option<&[u8]> {
    // The command name may itself contain spaces and parentheses.
    let name_end = stat.iter().rposition(|byte| *byte == b')')?;
    stat[name_end + 1..].split(|byte| *byte == b' ').nth(2)
}
