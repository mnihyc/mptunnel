use std::process::ExitCode;

// Official Linux archives are static musl builds. musl's allocator serves relay
// buffers by mapping and unmapping fresh pages around every read cycle and takes
// one process-wide lock per call, which costs more CPU than the cipher on bulk
// paths. Other targets keep their platform allocator.
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    disable_transparent_huge_pages();
    match mptunnel::app::run_from_env() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            mptunnel::app::report_fatal_error(&err);
            ExitCode::FAILURE
        }
    }
}

/// The allocator keeps one large sparsely used reservation. Where the host sets
/// transparent huge pages to `always`, first touches in it fault in whole 2 MiB
/// pages: a multi-hundred-millisecond stall in the first second of a transfer and
/// resident memory that grows in 2 MiB steps. A relay gains nothing from huge
/// pages, so opt this process out. Failure (old kernel, seccomp) only forgoes
/// that protection.
#[cfg(all(target_os = "linux", target_env = "musl"))]
fn disable_transparent_huge_pages() {
    let unused: libc::c_ulong = 0;
    let disable: libc::c_ulong = 1;
    // SAFETY: PR_SET_THP_DISABLE takes one integer flag and three zero
    // arguments, dereferences nothing and only changes this process's flag.
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, disable, unused, unused, unused);
    }
}
