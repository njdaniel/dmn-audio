//! Helpers the live tests share: measuring a tone's pitch, a silent virtual device pair made with
//! `pw-loopback`, and removing a stream's node from the graph. Test builds only.

use std::process::Command as Proc;
use std::time::{Duration, Instant};

/// The pitch of a steady tone in `samples`, taken as played at `rate` Hz, from its upward
/// swings. This is what shows a rate is real: the same samples read at another rate come out
/// at another pitch. A swing counts only when it goes from below minus a quarter of the peak
/// to above plus a quarter, so the near-silence around the tone (a resampler leaves traces
/// there) adds nothing.
pub(crate) fn tone_hz(samples: &[f32], rate: u32) -> f32 {
    let level = samples.iter().fold(0.0f32, |p, s| p.max(s.abs())) / 4.0;
    if level == 0.0 {
        return 0.0;
    }
    let mut low = false;
    let mut ups: Vec<usize> = Vec::new();
    for (i, &x) in samples.iter().enumerate() {
        if x < -level {
            low = true;
        } else if x > level && low {
            low = false;
            ups.push(i);
        }
    }
    match (ups.first(), ups.last()) {
        (Some(first), Some(last)) if last > first => {
            (ups.len() - 1) as f32 * rate as f32 / (last - first) as f32
        }
        _ => 0.0,
    }
}

/// A virtual microphone made by `pw-loopback`: an `Audio/Source` called `name` that plays
/// whatever is played into the `Audio/Sink` called `name-sink`. Both are nodes of this
/// test's own making; the process is killed, and so the nodes removed, on every exit
/// path (drop), a panic included.
pub(crate) struct Loopback(std::process::Child);

impl Loopback {
    pub(crate) fn new(name: &str) -> Self {
        let child = Proc::new("pw-loopback")
            .args(["-n", name, "-m", "[ MONO ]"])
            .arg(format!(
                "--capture-props=media.class=Audio/Sink node.name={name}-sink"
            ))
            .arg(format!(
                "--playback-props=media.class=Audio/Source node.name={name}"
            ))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("pw-loopback on PATH");
        Loopback(child)
    }
}

impl Drop for Loopback {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Poll `ok` every 20 ms until it holds; panic after `dur`.
pub(crate) fn wait_for(what: &str, dur: Duration, mut ok: impl FnMut() -> bool) {
    let t = Instant::now();
    while !ok() {
        assert!(t.elapsed() < dur, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The loudest sample.
pub(crate) fn peak(samples: &[f32]) -> f32 {
    samples.iter().fold(0.0, |p, s| p.max(s.abs()))
}

/// Remove one of a test's own nodes from the graph, as the server or a session manager can: the
/// one called `node` whose `target.object` is `target`. Panics, and removes nothing, unless
/// exactly one node fits, so that it never takes another program's.
pub(crate) fn destroy_own_node(node: &str, target: Option<&str>) {
    let pw_cli = |args: &[&str]| {
        let out = Proc::new("pw-cli").args(args).output();
        let out = out.expect("pw-cli on PATH");
        assert!(out.status.success(), "pw-cli {args:?}");
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    let mut wanted = vec![format!("node.name = \"{node}\"")];
    wanted.extend(target.map(|t| format!("target.object = \"{t}\"")));
    let nodes = pw_cli(&["ls", "Node"]);
    let ids: Vec<&str> = nodes
        .lines()
        .filter_map(|l| l.trim().strip_prefix("id ")?.split(',').next())
        .filter(|id| {
            let info = pw_cli(&["info", id]);
            wanted.iter().all(|w| info.contains(w))
        })
        .collect();
    assert_eq!(ids.len(), 1, "nodes with {wanted:?}: {ids:?}");
    pw_cli(&["destroy", ids[0]]);
}
