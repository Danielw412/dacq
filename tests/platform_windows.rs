//! What only Windows does: job objects, batch files, its way of passing arguments.
#![cfg(windows)]

use std::{
    env,
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::windows::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use dacq::{
    proc::{self, Process, Spec},
    proto::TreeRef,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ROLE: &str = "DACQ_TEST_ROLE";
const DIR: &str = "DACQ_TEST_DIR";

/// Not a test: the others run this binary again with a role, to have processes to work with.
#[test]
#[allow(clippy::zombie_processes)] // Leaving children behind is the point.
fn child() {
    let Ok(role) = env::var(ROLE) else { return };
    let dir = PathBuf::from(env::var_os(DIR).unwrap());
    let code = match role.split_once(':').unwrap_or((&role, "")) {
        ("exit", code) => code.parse::<u32>().unwrap() as i32,
        // Holds a file that nobody else can open while this process lives, then starts the next level.
        ("tree", level) => {
            let _held = hold(&dir.join(level));
            let level: u32 = level.parse().unwrap();
            if level > 0 {
                spawn(&format!("tree:{}", level - 1), &dir);
            }
            sleep(Duration::from_secs(60));
            0
        }
        ("leave", _) => {
            spawn("tree:1", &dir);
            await_tree(&dir, 1);
            7
        }
        ("cat", _) => {
            io::copy(&mut io::stdin(), &mut io::stdout()).unwrap();
            eprintln!("to stderr");
            0
        }
        ("memory", mb) => {
            let block = vec![1u8; mb.parse::<usize>().unwrap() << 20];
            let until = Instant::now() + Duration::from_millis(100);
            while Instant::now() < until {}
            File::create(dir.join("ready")).unwrap();
            while !dir.join("go").exists() {
                sleep(Duration::from_millis(10));
            }
            drop(block);
            0
        }
        ("args", _) => {
            let args: Vec<_> = env::args_os().skip_while(|a| a != "--").skip(1).collect();
            fs::write(dir.join("args"), format!("{args:?}")).unwrap();
            0
        }
        // A dacq process with a tree of its own.
        ("dacq", role) => runtime().block_on(async {
            let mut spec = spec(role, &dir);
            spec.stdin = Stdio::inherit();
            spec.stdout = Stdio::inherit();
            spec.stderr = Stdio::inherit();
            let mut p = Process::start(spec).unwrap();
            let TreeRef { pid, start } = p.tree();
            fs::write(dir.join("ref"), format!("{pid} {start}")).unwrap();
            p.wait().await.unwrap().code
        }),
        _ => panic!("no role {role}"),
    };
    std::process::exit(code)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn hold(file: &Path) -> File {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .share_mode(0)
        .open(file)
        .unwrap()
}

fn argv() -> Vec<OsString> {
    let me = env::current_exe().unwrap().into();
    let mut v = vec![me];
    v.extend(["child", "--exact", "--nocapture", "--"].map(OsString::from));
    v
}

fn spawn(role: &str, dir: &Path) -> std::process::Child {
    Command::new(&argv()[0])
        .args(&argv()[1..])
        .env(ROLE, role)
        .env(DIR, dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

fn spec(role: &str, dir: &Path) -> Spec {
    Spec {
        argv: argv(),
        dir: dir.to_owned(),
        env: vec![(ROLE.into(), role.into()), (DIR.into(), dir.into())],
        clear_env: false,
        stdin: Stdio::null(),
        stdout: Stdio::null(),
        stderr: Stdio::null(),
        low_priority: true,
    }
}

/// Whether the process that holds this file lives. Unlike a PID, a file cannot be reused.
fn held(file: &Path) -> bool {
    file.exists() && File::open(file).is_err()
}

fn await_tree(dir: &Path, top: u32) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !(0..=top).all(|n| held(&dir.join(n.to_string()))) {
        assert!(Instant::now() < deadline, "the tree did not start");
        sleep(Duration::from_millis(10));
    }
}

/// Fails if anything of a tree lives. `within` allows for a kill nobody waited for.
fn assert_gone(dir: &Path, top: u32, within: Duration) {
    let deadline = Instant::now() + within;
    for n in 0..=top {
        while held(&dir.join(n.to_string())) {
            assert!(Instant::now() < deadline, "level {n} survived");
            sleep(Duration::from_millis(5));
        }
    }
}

#[tokio::test]
async fn kill_ends_three_levels() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = Process::start(spec("tree:2", dir.path())).unwrap();
    await_tree(dir.path(), 2);
    assert!(proc::alive(p.tree()));
    p.kill().await.unwrap();
    assert_gone(dir.path(), 2, Duration::ZERO);
    assert!(!proc::alive(p.tree()));
    p.kill().await.unwrap();
    assert_ne!(p.wait().await.unwrap().code, 0);
}

#[tokio::test]
async fn dropping_ends_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    let p = Process::start(spec("tree:2", dir.path())).unwrap();
    await_tree(dir.path(), 2);
    drop(p);
    assert_gone(dir.path(), 2, Duration::from_secs(5));
}

#[tokio::test]
async fn background_children_end_with_the_command() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = Process::start(spec("leave", dir.path())).unwrap();
    assert_eq!(p.wait().await.unwrap().code, 7);
    assert_gone(dir.path(), 1, Duration::ZERO);
}

/// The dacq that dies runs inside a job of this test, as it does under an agent.
#[tokio::test]
async fn a_dacq_killed_hard_takes_its_tree_along() {
    let dir = tempfile::tempdir().unwrap();
    let mut outer = spawn("dacq:tree:2", dir.path());
    await_tree(dir.path(), 2);
    let tree = read_ref(dir.path());
    assert!(proc::alive(tree));
    outer.kill().unwrap();
    outer.wait().unwrap();
    assert_gone(dir.path(), 2, Duration::from_secs(5));
    assert!(!proc::alive(tree));
}

#[tokio::test]
async fn jobs_nest() {
    let dir = tempfile::tempdir().unwrap();
    let mut outer = Process::start(spec("dacq:tree:2", dir.path())).unwrap();
    await_tree(dir.path(), 2);
    let inner = read_ref(dir.path());
    assert!(proc::tree_rss(inner).unwrap() < outer.rss().unwrap());
    outer.kill().await.unwrap();
    assert_gone(dir.path(), 2, Duration::ZERO);
    assert!(!proc::alive(inner));
}

fn read_ref(dir: &Path) -> TreeRef {
    let text = fs::read_to_string(dir.join("ref")).unwrap();
    let (pid, start) = text.split_once(' ').unwrap();
    TreeRef {
        pid: pid.parse().unwrap(),
        start: start.parse().unwrap(),
    }
}

#[tokio::test]
async fn another_process_measures_and_kills_only_the_right_tree() {
    let dir = tempfile::tempdir().unwrap();
    let mut outer = spawn("dacq:tree:2", dir.path());
    await_tree(dir.path(), 2);
    let tree = read_ref(dir.path());
    assert!(proc::tree_rss(tree).unwrap() > 1 << 20);

    let reused = TreeRef {
        start: tree.start + 1,
        ..tree
    };
    assert!(!proc::alive(reused));
    proc::kill_tree(reused).await.unwrap();
    let gone = proc::tree_rss(reused).unwrap_err();
    assert_eq!(gone.kind(), io::ErrorKind::NotFound);
    await_tree(dir.path(), 2);

    proc::kill_tree(tree).await.unwrap();
    assert_gone(dir.path(), 2, Duration::ZERO);
    assert!(!proc::alive(tree));
    proc::kill_tree(tree).await.unwrap();
    // That dacq saw its command end, and passed on the code.
    assert_eq!(outer.wait().unwrap().code(), Some(1));
}

#[tokio::test]
async fn exit_codes_pass_through() {
    let dir = tempfile::tempdir().unwrap();
    // The last is STATUS_CONTROL_C_EXIT, which is negative as an i32.
    for code in [0, 1, 255, 256, 3221225786u32] {
        let mut p = Process::start(spec(&format!("exit:{code}"), dir.path())).unwrap();
        assert_eq!(p.wait().await.unwrap().code, code as i32);
    }
}

#[tokio::test]
async fn peak_current_memory_and_cpu_cover_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    // One level down, so that it counts only if children do.
    let mut p = Process::start(spec("dacq:memory:200", dir.path())).unwrap();
    while !dir.path().join("ready").exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mb = |b: u64| b >> 20;
    let now = mb(p.rss().unwrap());
    assert!((200..300).contains(&now), "{now} MB");
    assert_eq!(mb(proc::tree_rss(p.tree()).unwrap()), now);
    File::create(dir.path().join("go")).unwrap();
    let o = p.wait().await.unwrap();
    assert!((200..300).contains(&mb(o.peak_rss)), "{o:?}");
    assert!((90..5000).contains(&o.cpu_ms), "{o:?}");
    assert!(p.rss().unwrap() < 1 << 20);
}

#[tokio::test]
async fn streams_work_as_pipes_files_and_inherited() {
    let dir = tempfile::tempdir().unwrap();
    let text = "line\n".repeat(50_000);

    let mut s = spec("cat", dir.path());
    s.stdin = Stdio::piped();
    s.stdout = Stdio::piped();
    s.stderr = Stdio::piped();
    let mut p = Process::start(s).unwrap();
    let (mut i, mut o, mut e) = (
        p.take_stdin().unwrap(),
        p.take_stdout().unwrap(),
        p.take_stderr().unwrap(),
    );
    assert!(p.take_stdout().is_none());
    let (mut out, mut err) = (String::new(), String::new());
    let (_, a, b) = tokio::join!(
        async {
            i.write_all(text.as_bytes()).await.unwrap();
            i.shutdown().await.unwrap();
        },
        o.read_to_string(&mut out),
        e.read_to_string(&mut err)
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(p.wait().await.unwrap().code, 0);
    // The test harness in the child prints a line first.
    assert!(out.ends_with(&text) && err.ends_with("to stderr\n"));

    let at = |n: &str| dir.path().join(n);
    fs::write(at("in"), &text).unwrap();
    let mut s = spec("cat", dir.path());
    s.stdin = File::open(at("in")).unwrap().into();
    s.stdout = File::create(at("out")).unwrap().into();
    s.stderr = File::create(at("err")).unwrap().into();
    Process::start(s).unwrap().wait().await.unwrap();
    assert!(fs::read_to_string(at("out")).unwrap().ends_with(&text));
    assert_eq!(fs::read_to_string(at("err")).unwrap(), "to stderr\n");

    // What a dacq process inherited goes on to its command.
    let mut outer = Command::new(&argv()[0])
        .args(&argv()[1..])
        .env(ROLE, "dacq:cat")
        .env(DIR, dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    outer.stdin.take().unwrap().write_all(b"typed").unwrap();
    let out = outer.wait_with_output().unwrap();
    assert!(out.stdout.ends_with(b"typed") && out.stderr.ends_with(b"to stderr\n"));
}

const NASTY: &[&str] = &[
    "",
    "plain",
    "with space",
    "a\"b",
    "\"quoted\"",
    "\"a\" & \"b\"",
    "%PATH%",
    "100%",
    "%",
    "a^b",
    "a&b",
    "a & calc",
    "!x!",
    "a|b>c<d",
    "(x)",
    "back\\slash\\",
    "sp ace\\",
    "\\\"",
    "\\\\\"x\\",
    "[a-z]?",
    "it's",
    "*.toml",
    "{a,b}",
    "~",
    "a;b,c=d",
    "@x",
    "ünï→",
    "--flag=\"x y\"",
];

async fn args_seen(program: &Path, args: &[&str], dir: &Path) -> io::Result<String> {
    let _ = fs::remove_file(dir.join("args"));
    let mut s = spec("args", dir);
    s.argv.splice(..1, [program.into()]);
    s.argv.extend(args.iter().map(OsString::from));
    let code = Process::start(s)?.wait().await?.code;
    assert_eq!(code, 0, "{args:?}");
    Ok(fs::read_to_string(dir.join("args")).unwrap())
}

/// A shim like the one npm writes.
fn shim(dir: &Path, name: &str) -> PathBuf {
    let file = dir.join(name);
    let me = env::current_exe().unwrap();
    fs::write(
        &file,
        // npm puts the call behind a goto that fails, which is how it avoids a "Terminate batch job?".
        format!(
            "@ECHO off\r\nSETLOCAL\r\nSET \"_prog={}\"\r\n\
             endLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & \"%_prog%\" %*\r\n",
            me.display()
        ),
    )
    .unwrap();
    file
}

#[tokio::test]
async fn arguments_arrive_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let me = env::current_exe().unwrap();
    let shim = shim(dir.path(), "my shim.cmd");
    for program in [&me, &shim] {
        assert_eq!(
            args_seen(program, NASTY, dir.path()).await.unwrap(),
            format!("{NASTY:?}"),
            "{program:?}"
        );
    }
    let odd = ["two\nlines", "a\r\nb", "cr\r"];
    let seen = args_seen(&me, &odd, dir.path()).await.unwrap();
    assert_eq!(seen, format!("{odd:?}"));
    for bad in odd {
        // cmd.exe has no way to write these.
        let e = args_seen(&shim, &[bad], dir.path()).await.unwrap_err();
        assert!(e.to_string().contains("line break"), "{e}");
    }
    let e = args_seen(&me, &["'\0"], dir.path()).await.unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::InvalidInput, "{e}");
}

/// Runs a program and returns its exit code and output.
async fn output(argv: Vec<OsString>, dir: &Path) -> (i32, String) {
    let mut s = spec("", dir);
    s.argv = argv;
    s.stdout = Stdio::piped();
    let mut p = Process::start(s).unwrap();
    let mut text = String::new();
    let mut o = p.take_stdout().unwrap();
    o.read_to_string(&mut text).await.unwrap();
    (p.wait().await.unwrap().code, text)
}

/// Git's bash and the tools that come with it expand what they find unquoted, `*` and `'` too. It is
/// what most agents use as a shell.
#[tokio::test]
async fn arguments_arrive_exactly_in_git_bash() {
    let bash = Path::new(&env::var_os("ProgramFiles").unwrap()).join(r"Git\bin\bash.exe");
    if !bash.exists() {
        return println!("skipped: no Git bash");
    }
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("x.toml"), "").unwrap();
    let mut argv: Vec<OsString> = vec![bash.into()];
    argv.extend(["-c", "printf '<%s>\\n' \"$@\"", "_"].map(OsString::from));
    argv.extend(NASTY.iter().map(OsString::from));
    let want: String = NASTY.iter().map(|a| format!("<{a}>\n")).collect();
    assert_eq!(output(argv, dir.path()).await, (0, want));
}

#[tokio::test]
async fn npm_runs_through_its_shim() {
    let dir = tempfile::tempdir().unwrap();
    let argv = ["npm", "--version"].map(OsString::from).to_vec();
    let (code, version) = output(argv, dir.path()).await;
    assert!(
        code == 0 && version.trim().split('.').count() == 3,
        "{version}"
    );
}

/// `canonicalize` gives such paths, and cmd.exe on its own would go to C:\Windows instead.
#[tokio::test]
async fn a_verbatim_directory_works_with_batch_files() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("where.cmd"), "@cd\r\n").unwrap();
    let verbatim = dir.path().canonicalize().unwrap();
    assert!(verbatim.to_str().unwrap().starts_with(r"\\?\"));
    for program in ["./where", r".\where.cmd"] {
        let (code, text) = output(vec![program.into()], &verbatim).await;
        let went = Path::new(text.trim()).canonicalize().unwrap();
        assert_eq!((code, went), (0, verbatim.clone()), "{program}");
    }
}

#[tokio::test]
async fn commands_are_found_as_a_shell_would() {
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("bin");
    fs::create_dir(&bin).unwrap();
    shim(&bin, "tool.cmd");
    // What npm puts next to it for Unix shells.
    fs::write(bin.join("tool"), "#!/bin/sh\n").unwrap();
    fs::write(bin.join("script.sh"), "#!/bin/sh\n").unwrap();

    let start = |program: &str| {
        let mut s = spec("exit:3", dir.path());
        s.argv.splice(..1, [program.into()]);
        s.env.push(("Path".into(), bin.clone().into()));
        Process::start(s)
    };
    for program in ["tool", "TOOL.CMD", "./bin/tool", r"bin\tool.cmd"] {
        let code = start(program).unwrap().wait().await.unwrap().code;
        assert_eq!(code, 3, "{program}");
    }
    for program in ["missing", "script.sh", "./bin/script.sh", "./tool", "bin"] {
        let e = start(program).err().unwrap();
        assert_eq!(e.kind(), io::ErrorKind::NotFound, "{program}");
        assert!(e.to_string().contains(program), "{e}");
    }
}

#[tokio::test]
async fn low_priority_reaches_the_whole_tree() {
    let dir = tempfile::tempdir().unwrap();
    let argv = [
        "cmd",
        "/c",
        "powershell -NoProfile -Command (Get-Process -Id $PID).PriorityClass",
    ];
    let class = |low| {
        let mut s = spec("", dir.path());
        s.argv = argv.map(OsString::from).to_vec();
        s.low_priority = low;
        s.stdout = Stdio::piped();
        async {
            let mut p = Process::start(s).unwrap();
            let mut text = String::new();
            let mut o = p.take_stdout().unwrap();
            o.read_to_string(&mut text).await.unwrap();
            text
        }
    };
    let (low, same) = tokio::join!(class(true), class(false));
    assert_eq!(low.trim(), "BelowNormal");
    // Not always "Normal": CI runs its tests at a low priority already, and children inherit that.
    let without_dacq = Command::new(argv[0]).args(&argv[1..]).output().unwrap();
    assert_eq!(same.as_bytes(), without_dacq.stdout);
}

/// Prints what one reading costs: `cargo test --test platform_windows -- --nocapture cost`.
#[tokio::test]
async fn a_reading_costs_microseconds() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = Process::start(spec("tree:2", dir.path())).unwrap();
    await_tree(dir.path(), 2);
    let tree = p.tree();
    let mut sampler = dacq::metrics::Sampler::default();
    let time = |what: &str, f: &mut dyn FnMut()| {
        let t = Instant::now();
        for _ in 0..1000 {
            f();
        }
        let each = t.elapsed() / 1000;
        println!("{what}: {each:?}");
        assert!(each < Duration::from_millis(1), "{what}: {each:?}");
    };
    time("Sampler::sample", &mut || {
        sampler.sample();
    });
    time("tree_rss", &mut || {
        proc::tree_rss(tree).unwrap();
    });
    time("alive", &mut || assert!(proc::alive(tree)));
    p.kill().await.unwrap();
}
