// SPDX-License-Identifier: GPL-3.0-only
//! Run a small seeded counting workload on local threads with manifests.
//!
//!   local_workload --adapters
//!   local_workload --adapter local OUTPUT ITEMS PARTITIONS SEED CPU_BUDGET
//!
//! Each task counts points with x^2 + y^2 < 1 for x and y uniform in [0, 1),
//! in integer arithmetic. Exit status: 2 invalid request, 3 adapter not
//! available in this build. An unavailable adapter never runs locally.
use gw_compute::workload::{Adapter, SplitMix64, Task, Workload};
use gw_compute::JobResources;
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

fn count_inside(task: &Task) -> u64 {
    let mut rng = SplitMix64::new(task.seed);
    (task.start..task.end).filter(|_| {
        let bits = rng.next_u64();
        let (x, y) = (u128::from(bits >> 32), u128::from(bits & 0xffff_ffff));
        x * x + y * y < 1 << 64
    }).count() as u64
}

/// Publish complete content only, and never replace an existing file.
fn commit(path: &Path, content: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    let partial = path.with_extension("partial");
    let mut file = OpenOptions::new().write(true).create_new(true).open(&partial)?;
    file.write_all(content.as_bytes())?;
    file.sync_all()?;
    fs::hard_link(&partial, path)?;
    fs::remove_file(&partial)?;
    let mut permissions = File::open(path)?.metadata()?.permissions();
    permissions.set_readonly(true);
    fs::set_permissions(path, permissions)?;
    Ok(())
}

fn manifest(workload: &Workload) -> String {
    let r = workload.resources();
    let tasks: Vec<String> = workload.tasks().map(|t| format!(
        "    {{\"index\": {}, \"start\": {}, \"end\": {}, \"seed\": \"{:016x}\", \"output\": \"tasks/{:04}.json\"}}",
        t.index, t.start, t.end, t.seed, t.index)).collect();
    format!("{{\n  \"schema\": \"gw-compute/workload/1\",\n  \"operation\": \"count-points-in-quarter-disc\",\n  \
        \"items\": {},\n  \"partitions\": {},\n  \"seed\": {},\n  \"resources_per_task\": {{\"cpu_cores\": {}, \
        \"memory_bytes\": {}, \"walltime_seconds\": {}, \"accelerator_count\": {}}},\n  \"tasks\": [\n{}\n  ]\n}}\n",
        workload.items(), workload.partitions(), workload.seed(), r.cpu_cores, r.memory_bytes,
        r.walltime_seconds, r.accelerator_count, tasks.join(",\n"))
}

fn run(args: &[String]) -> Result<(), Box<dyn Error + Send + Sync>> {
    let root = Path::new(&args[0]);
    let resources = JobResources::new(1, 64 << 20, 60, 0)?;
    let budget: u32 = args[4].parse()?;
    let workers = budget / resources.cpu_cores.get();
    if workers == 0 {
        return Err("CPU budget is smaller than one task request".into());
    }
    let workload = Workload::new(args[1].parse()?, args[2].parse()?, args[3].parse()?, resources)?;
    fs::create_dir_all(root.parent().unwrap_or(Path::new(".")))?;
    fs::create_dir(root)?;
    fs::create_dir(root.join("tasks"))?;
    commit(&root.join("workload.json"), &manifest(&workload))?;

    let tasks: Vec<Task> = workload.tasks().collect();
    let next = AtomicUsize::new(0);
    let work = || -> Result<Vec<(u32, f64)>, Box<dyn Error + Send + Sync>> {
        let mut done = Vec::new();
        while let Some(task) = tasks.get(next.fetch_add(1, Ordering::Relaxed)) {
            let start = Instant::now();
            let inside = count_inside(task);
            commit(&root.join(format!("tasks/{:04}.json", task.index)), &format!(
                "{{\"schema\": \"gw-compute/task-output/1\", \"index\": {}, \"items\": {}, \"inside\": {}}}\n",
                task.index, task.end - task.start, inside))?;
            done.push((task.index, start.elapsed().as_secs_f64()));
        }
        Ok(done)
    };
    let mut states = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers.min(workload.partitions())).map(|_| scope.spawn(work)).collect();
        handles.into_iter().map(|h| h.join().expect("worker panicked")).collect::<Result<Vec<_>, _>>()
    })?.concat();
    states.sort_by_key(|s| s.0);
    let rows: Vec<String> = states.iter().map(|(index, seconds)| format!(
        "    {{\"index\": {index}, \"state\": \"completed\", \"seconds\": {seconds:.6}}}")).collect();
    commit(&root.join("execution.json"), &format!(
        "{{\n  \"schema\": \"gw-compute/execution/1\",\n  \"adapter\": \"local\",\n  \"cpu_budget\": {budget},\n  \
         \"workers\": {},\n  \"enforced\": {{\"cpu_cores\": true, \"memory_bytes\": false, \"walltime_seconds\": false}},\n  \
         \"tasks\": [\n{}\n  ]\n}}\n", workers.min(workload.partitions()), rows.join(",\n")))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args == ["--adapters"] {
        let states: Vec<String> = Adapter::ALL.iter()
            .map(|a| format!("\"{}\": {}", a.name(), a.available())).collect();
        println!("{{{}}}", states.join(", "));
        return ExitCode::SUCCESS;
    }
    if args.len() != 7 || args[0] != "--adapter" {
        eprintln!("usage: local_workload --adapters | --adapter NAME OUTPUT ITEMS PARTITIONS SEED CPU_BUDGET");
        return ExitCode::from(2);
    }
    match Adapter::ALL.iter().find(|a| a.name() == args[1]) {
        Some(adapter) if adapter.available() => {}
        _ => {
            eprintln!("adapter not available in this build: {}", args[1]);
            return ExitCode::from(3);
        }
    }
    match run(&args[2..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}
