#[cfg(all(target_os = "linux", feature = "ebpf"))]
mod ebpf_impl {
    use std::convert::TryInto;
    use std::path::Path;
    use std::sync::Mutex;

    use aya::programs::TracePoint;
    use aya::Ebpf;
    use once_cell::sync::Lazy;

    static SECURITY_ENGINE: Lazy<Mutex<Option<SecurityEngine>>> = Lazy::new(|| Mutex::new(None));

    struct SecurityEngine {
        _bpf: Ebpf,
        attached_hooks: Vec<String>,
    }

    pub fn init_security_engine() -> Result<(), String> {
        let mode = std::env::var("FABRIC_SECURITY_MODE").unwrap_or_else(|_| "aya".into());
        let ebpf_object = std::env::var("FABRIC_EBPF_OBJECT")
            .unwrap_or_else(|_| "/etc/fabric/fabric-guard.bpf.o".into());

        if matches!(mode.as_str(), "off" | "disabled" | "none") {
            tracing::info!("SecurityGuard: disabled via FABRIC_SECURITY_MODE={}", mode);
            return Ok(());
        }

        let mut engine_guard = SECURITY_ENGINE
            .lock()
            .map_err(|_| "SecurityGuard: mutex poisoned".to_string())?;
        if let Some(engine) = engine_guard.as_ref() {
            tracing::info!(hooks = ?engine.attached_hooks, "SecurityGuard: Aya already initialized");
            return Ok(());
        }

        if !Path::new(&ebpf_object).exists() {
            tracing::warn!(
                path = %ebpf_object,
                mode = %mode,
                "SecurityGuard: eBPF object not found; skipping Aya attach"
            );
            return Ok(());
        }

        let mut bpf = Ebpf::load_file(&ebpf_object)
            .map_err(|err| format!("SecurityGuard: Aya failed to load {ebpf_object}: {err}"))?;
        let mut attached_hooks = Vec::new();

        if attach_tracepoint(
            &mut bpf,
            &std::env::var("FABRIC_EBPF_EXECVE_PROGRAM")
                .unwrap_or_else(|_| "sys_enter_execve".into()),
            "syscalls",
            "sys_enter_execve",
        )? {
            attached_hooks.push("syscalls/sys_enter_execve".to_string());
        }

        if attach_tracepoint(
            &mut bpf,
            &std::env::var("FABRIC_EBPF_CONNECT_PROGRAM")
                .unwrap_or_else(|_| "sys_enter_connect".into()),
            "syscalls",
            "sys_enter_connect",
        )? {
            attached_hooks.push("syscalls/sys_enter_connect".to_string());
        }

        if attached_hooks.is_empty() {
            return Err(format!(
                "SecurityGuard: Aya loaded {ebpf_object} but no configured tracepoint programs were found"
            ));
        }

        tracing::info!(
            path = %ebpf_object,
            hooks = ?attached_hooks,
            "SecurityGuard: Aya attached eBPF tracepoints"
        );

        *engine_guard = Some(SecurityEngine {
            _bpf: bpf,
            attached_hooks,
        });
        Ok(())
    }

    fn attach_tracepoint(
        bpf: &mut Ebpf,
        program_name: &str,
        category: &str,
        tracepoint_name: &str,
    ) -> Result<bool, String> {
        let Some(program) = bpf.program_mut(program_name) else {
            tracing::warn!(
                program = %program_name,
                category = %category,
                tracepoint = %tracepoint_name,
                "SecurityGuard: Aya program not found in object"
            );
            return Ok(false);
        };

        let tracepoint: &mut TracePoint = program.try_into().map_err(|err| {
            format!("SecurityGuard: {program_name} is not a tracepoint program: {err}")
        })?;
        tracepoint
            .load()
            .map_err(|err| format!("SecurityGuard: failed to load {program_name}: {err}"))?;
        tracepoint
            .attach(category, tracepoint_name)
            .map_err(|err| {
                format!(
                    "SecurityGuard: failed to attach {program_name} to {category}/{tracepoint_name}: {err}"
                )
            })?;

        Ok(true)
    }
}

/// Initialise the eBPF security engine.
///
/// On Linux with the `ebpf` feature this loads and attaches tracepoints.
/// On other platforms (e.g. macOS for development) it is a no-op stub.
pub fn init_security_engine() -> Result<(), String> {
    #[cfg(all(target_os = "linux", feature = "ebpf"))]
    return ebpf_impl::init_security_engine();

    #[cfg(not(all(target_os = "linux", feature = "ebpf")))]
    {
        tracing::debug!("SecurityGuard: eBPF not available on this platform/build; skipping");
        Ok(())
    }
}
