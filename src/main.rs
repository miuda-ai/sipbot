use anyhow::Result;
use clap::{Parser, Subcommand};
use futures::future::join_all;
use sipbot::config::{AccountConfig, Config, DEFAULT_TS_JUMP_TOLERANCE_MS};
use sipbot::csv_stats::{CsvStatsRecorder, write_final_summary};
use sipbot::sip;
use sipbot::stats::CallStats;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::time::ChronoLocal;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Path to the configuration file
    #[arg(short = 'C', long, global = true)]
    conf: Option<PathBuf>,

    /// External IP address
    #[arg(short = 'E', long, global = true)]
    external: Option<String>,

    #[command(subcommand)]
    command: Commands,

    #[arg(short, long, global = true)]
    verbose: bool,

    /// WebSocket URL for SIP-over-WebSocket (e.g. wss://host:8443/ws).
    /// Implicitly enables WebRTC mode.
    #[arg(long, global = true)]
    ws_url: Option<String>,

    /// Path to a PEM CA bundle used to verify SIPS/TLS peers
    /// (default: system bundle; env SIPBOT_TLS_CA also works).
    #[arg(long, global = true)]
    tls_ca: Option<String>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Initiate a call
    Call {
        /// Target URI (e.g., sip:user@domain)
        #[arg(short, long)]
        target: Option<String>,
        /// Username (e.g., sipbot)
        #[arg(short, long, alias = "caller")]
        username: Option<String>,
        /// Auth username (optional)
        #[arg(long)]
        auth_user: Option<String>,
        /// Auth password
        #[arg(short = 'p', long)]
        password: Option<String>,
        /// Register to SIP server before calling (optional domain)
        #[arg(short = 'r', long, num_args = 0..=1, default_missing_value = "")]
        register: Option<String>,
        /// From URI user part for outbound calls (e.g., anonymous)
        #[arg(long)]
        from: Option<String>,
        /// Hangup after seconds
        #[arg(long)]
        hangup: Option<u64>,
        /// Play file (wav)
        #[arg(long)]
        play: Option<String>,
        /// Use local audio device for playback and capture
        #[arg(long)]
        local: bool,
        /// Record to file (wav)
        #[arg(long)]
        record: Option<String>,
        /// Enable SRTP/SDES
        #[arg(long)]
        srtp: bool,
        /// Enable WebRTC (ICE+DTLS) and +sip.ice in Contact
        #[arg(long)]
        webrtc: bool,
        /// Enable NACK
        #[arg(long)]
        nack: bool,
        /// Enable Jitter Buffer
        #[arg(long)]
        jitter: bool,
        /// Total number of calls to make
        #[arg(long, default_value = "1")]
        total: u32,
        /// Calls per second
        #[arg(long, default_value = "1")]
        cps: u32,
        /// Cancel probability (0-99%)
        #[arg(long, default_value = "0")]
        cancel_prob: u8,
        /// Codecs to use (e.g., opus,g722,pcmu)
        #[arg(long, value_delimiter = ',')]
        codecs: Option<Vec<String>>,
        /// Enable audio quality analysis for this call
        #[arg(long)]
        audio_quality: bool,
        /// RTP timestamp-jump tolerance (ms) for seq/ts glitch statistics
        #[arg(long, default_value_t = DEFAULT_TS_JUMP_TOLERANCE_MS)]
        jump_warn_ms: u32,
        /// Custom headers (e.g., -H 'X-Custom: value')
        #[arg(short = 'H', long = "header")]
        headers: Option<Vec<String>>,
        /// Output statistics to CSV file
        #[arg(long)]
        csv_output: Option<String>,
        /// CSV output interval in seconds
        #[arg(long, default_value = "5")]
        csv_interval: u64,
        /// Bind address (e.g., 0.0.0.0:5060)
        #[arg(short, long)]
        addr: Option<String>,
        /// DTMF flow after answer: "1s:2,1.5s:#" means send '2' after 1s, then '#' after 1.5s
        #[arg(long)]
        dtmf_flows: Option<String>,
        /// Re-INVITE flow after answer: "5s:hold,10s:resume" means send hold after 5s, resume after 10s
        #[arg(long)]
        reinvite_flows: Option<String>,
        /// SIP INFO flow after answer: "3s:application/json:{\"k\":\"v\"};5s:application/dtmf-relay:Signal=5"
        ///
        /// Entries are semicolon-separated. Each: <delay>:<content_type>:<body>. Use \n for newlines in body.
        #[arg(long)]
        info_flows: Option<String>,
        /// Send an in-dialog REFER to this URI after the call is established (transfer test)
        #[arg(long)]
        refer_to: Option<String>,
        /// Delay in seconds before the REFER is sent (default 1)
        #[arg(long, default_value = "1")]
        refer_delay: u64,
        /// Send an in-dialog UPDATE every N seconds after answer
        /// (session-refresh / rolling-handover probe: a swallowed UPDATE
        /// means the handover lost in-dialog signaling)
        #[arg(long)]
        update_interval: Option<u64>,
        /// Hang up when an UPDATE gets no final response (mimic JsSIP
        /// terminate-on-refresh-timeout)
        #[arg(long)]
        update_fatal: bool,
    },
    /// Wait for incoming calls
    Wait {
        /// Bind address (e.g., 0.0.0.0:5060)
        #[arg(short, long, default_value = "0.0.0.0:5060")]
        addr: String,
        /// Username (e.g., sipbot)
        #[arg(short, long)]
        username: Option<String>,
        /// Auth username (optional)
        #[arg(long)]
        auth_user: Option<String>,
        /// Domain/Realm (e.g., 127.0.0.1)
        #[arg(short, long, alias = "realm")]
        domain: Option<String>,
        /// Password for registration
        #[arg(short, long)]
        password: Option<String>,
        /// Register to SIP server (optional domain)
        #[arg(short = 'r', long, num_args = 0..=1, default_missing_value = "")]
        register: Option<String>,
        /// Ringback file (wav). Flag without value = built-in ringing.wav (play to end, then answer)
        #[arg(long, num_args = 0..=1, default_missing_value = "")]
        ringback: Option<String>,
        /// Ring duration in seconds (caps the ring stage; optional with --ringback)
        #[arg(long)]
        ring_duration: Option<u64>,
        /// Answer and play file (wav)
        #[arg(long)]
        answer: Option<String>,
        /// Answer and echo
        #[arg(long)]
        echo: bool,
        /// Answer and use local audio device
        #[arg(long)]
        local: bool,
        /// Hangup after seconds
        #[arg(long)]
        hangup: Option<u64>,
        /// Reject with code (e.g. 486, 603)
        #[arg(long)]
        reject: Option<u16>,
        /// Reject probability (1-99%)
        #[arg(long)]
        reject_prob: Option<u8>,
        /// Enable SRTP/SDES
        #[arg(long)]
        srtp: bool,
        /// Enable WebRTC (ICE+DTLS) and +sip.ice in Contact
        #[arg(long)]
        webrtc: bool,
        /// Enable NACK
        #[arg(long)]
        nack: bool,
        /// Enable Jitter Buffer
        #[arg(long)]
        jitter: bool,
        /// Codecs to use (e.g., opus,g722,pcmu)
        #[arg(long, value_delimiter = ',')]
        codecs: Option<Vec<String>>,
        /// Enable audio quality analysis for this call
        #[arg(long)]
        audio_quality: bool,
        /// RTP timestamp-jump tolerance (ms) for seq/ts glitch statistics
        #[arg(long, default_value_t = DEFAULT_TS_JUMP_TOLERANCE_MS)]
        jump_warn_ms: u32,
        /// Custom headers (e.g., -H 'X-Custom: value')
        #[arg(short = 'H', long = "header")]
        headers: Option<Vec<String>>,
        /// Record to file (wav). If multiple calls arrive, the filename is suffixed with a timestamp and call id.
        #[arg(long)]
        record: Option<String>,
        /// Reject inbound REFER with this status code (e.g. 405, 486)
        #[arg(long)]
        refer_reject: Option<u16>,
    },
    /// Send OPTIONS request
    Options {
        /// Target URI (e.g., sip:user@domain)
        target: Option<String>,
    },
    /// Send INFO request
    Info {
        /// Target URI (e.g., sip:user@domain)
        target: Option<String>,
    },
    /// Start the web answer-test server (serve mode): HTTP UI + API + one SIP
    /// bot per configured account.
    Serve {
        /// HTTP listen address for the web UI/API (e.g., 0.0.0.0:8080)
        #[arg(long)]
        http: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let log_level = match &args.verbose {
        true => "info",
        _ => "error",
    };

    let timer = ChronoLocal::new("%Y-%m-%d %H:%M:%S%.6f%:z".to_string());
    tracing_subscriber::fmt()
        .with_timer(timer)
        .with_line_number(true)
        .with_file(true)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(log_level)),
        )
        .init();

    let config_path = if let Some(path) = args.conf {
        path
    } else {
        let home = std::env::home_dir().expect("Can't get home directory");
        PathBuf::from(home).join(".sipbot.toml")
    };

    let mut config = if config_path.exists() {
        info!("Loading configuration from {:?}", config_path);
        Config::load(&config_path).await?
    } else {
        match &args.command {
            Commands::Options { .. } | Commands::Info { .. } => {
                info!(
                    "Configuration file not found, using default configuration for standalone command"
                );
                Config {
                    addr: Some("0.0.0.0:0".to_string()),
                    http_addr: None,
                    media_dir: None,
                    strategies: Vec::new(),
                    outbound_profiles: Vec::new(),
                    records_dir: None,
                    external_ip: None,
                    ice_servers: None,
                    turn_username: None,
                    turn_credential: None,
                    recorders: None,
                    ws_url: None,
                    tls_ca: args.tls_ca.clone(),
                    accounts: vec![AccountConfig {
                        username: "sipbot".to_string(),
                        domain: "127.0.0.1".to_string(),
                        register: Some(false),
                        ..Default::default()
                    }],
                }
            }
            Commands::Call {
                target: Some(_),
                codecs,
                addr,
                audio_quality: _,
                ..
            } => {
                info!(
                    "Configuration file not found, using default configuration for standalone command"
                );
                Config {
                    addr: Some(addr.clone().unwrap_or_else(|| "0.0.0.0:0".to_string())),
                    http_addr: None,
                    media_dir: None,
                    strategies: Vec::new(),
                    outbound_profiles: Vec::new(),
                    records_dir: None,
                    external_ip: None,
                    ice_servers: None,
                    turn_username: None,
                    turn_credential: None,
                    recorders: None,
                    ws_url: None,
                    tls_ca: args.tls_ca.clone(),
                    accounts: vec![AccountConfig {
                        username: "sipbot".to_string(),
                        domain: "127.0.0.1".to_string(),
                        register: Some(false),
                        codecs: codecs.clone(),
                        ..Default::default()
                    }],
                }
            }
            Commands::Wait {
                addr,
                username,
                auth_user,
                domain,
                password,
                register,
                ringback,
                ring_duration,
                answer,
                echo,
                local,
                hangup,
                reject,
                reject_prob,
                srtp,
                nack,
                jitter,
                codecs,
                audio_quality: _,
                headers,
                ..
            } => {
                info!("Configuration file not found, using default configuration for wait command");

                let ring_config = if ringback.is_some() || ring_duration.is_some() {
                    Some(sipbot::config::RingConfig {
                        duration_secs: *ring_duration,
                        ringback: ringback.clone(),
                        local: Some(*local),
                    })
                } else {
                    None
                };

                let answer_config = if *echo {
                    Some(sipbot::config::AnswerConfig::Echo)
                } else if *local {
                    Some(sipbot::config::AnswerConfig::Local)
                } else if let Some(file) = answer {
                    Some(sipbot::config::AnswerConfig::Play {
                        wav_file: file.clone(),
                    })
                } else {
                    None
                };

                let hangup_config = if let Some(code) = reject {
                    Some(sipbot::config::HangupConfig {
                        code: *code,
                        after_secs: None,
                        mode: None,
                    })
                } else if let Some(secs) = hangup {
                    Some(sipbot::config::HangupConfig {
                        code: 200,
                        after_secs: Some(*secs),
                        mode: None,
                    })
                } else {
                    None
                };

                let is_register = register.is_some() || password.is_some();
                info!("Parsed config: nack={}, jitter={}", *nack, *jitter);
                let reg_target = if let Some(r) = register {
                    if r.is_empty() {
                        None
                    } else {
                        Some(r.trim_start_matches("sip:").to_string())
                    }
                } else {
                    None
                };

                Config {
                    addr: Some(addr.clone()),
                    http_addr: None,
                    media_dir: None,
                    strategies: Vec::new(),
                    outbound_profiles: Vec::new(),
                    records_dir: None,
                    external_ip: None,
                    ice_servers: None,
                    turn_username: None,
                    turn_credential: None,
                    recorders: None,
                    ws_url: None,
                    tls_ca: args.tls_ca.clone(),
                    accounts: vec![AccountConfig {
                        username: username.clone().unwrap_or("sipbot".to_string()),
                        auth_username: auth_user.clone(),
                        domain: domain
                            .clone()
                            .or(reg_target.clone())
                            .unwrap_or("127.0.0.1".to_string()),
                        password: password.clone(),
                        proxy: reg_target,
                        register: Some(is_register),
                        srtp_enabled: Some(*srtp),
                        nack_enabled: Some(*nack),
                        jitter_buffer_enabled: Some(*jitter),
                        reject_prob: *reject_prob,
                        ring: ring_config,
                        answer: answer_config,
                        hangup: hangup_config,
                        codecs: codecs.clone(),
                        headers: headers.clone(),
                        ..Default::default()
                    }],
                }
            }
            _ => {
                info!("Loading configuration from {:?}", config_path);
                Config::load(&config_path).await?
            }
        }
    };

    // Inject configured ICE servers (TURN/STUN) for WebRTC sessions.
    if config.ice_servers.is_some() {
        sipbot::media::set_configured_ice_servers(Some((
            config.ice_servers.clone().unwrap_or_default(),
            config.turn_username.clone(),
            config.turn_credential.clone(),
        )));
    }

    if let Some(external_ip) = args.external {
        config.external_ip = Some(external_ip);
    }

    // serve mode: spawn bots + web UI, bypassing CLI override plumbing.
    if let Commands::Serve { http } = &args.command {
        if let Some(h) = http {
            config.http_addr = Some(h.clone());
        }
        let cancel_token = CancellationToken::new();
        return sipbot::web::run_serve(config, config_path, args.verbose, cancel_token).await;
    }

    let (
        command_name,
        target_override,
        caller_override,
        auth_user_override,
        password_override,
        hangup_override,
        play_file_override,
        record_override,
        srtp_override,
        webrtc_override,
        nack_override,
        jitter_buffer_override,
        local_override,
        total_calls,
        cps,
        register_override,
        proxy_override,
        cancel_prob_override,
        codecs_override,
        headers_override,
        csv_output_path,
        csv_interval,
        from_override,
        addr_override,
        _audio_quality_flag,
        jump_warn_ms_override,
        dtmf_flows_override,
        reinvite_flows_override,
        info_flows_override,
    ) = match &args.command {
        Commands::Call {
            target,
            username,
            auth_user,
            password,
            register,
            from,
            hangup,
            play,
            local,
            record,
            srtp,
            webrtc,
            nack,
            jitter,
            total,
            cps,
            cancel_prob,
            codecs,
            audio_quality,
            headers,
            csv_output,
            csv_interval,
            addr,
            dtmf_flows,
            reinvite_flows,
            info_flows,
            jump_warn_ms,
            ..
        } => {
            let is_register = register.is_some() || password.is_some();
            let reg_target = if let Some(r) = register {
                if r.is_empty() {
                    None
                } else {
                    Some(r.trim_start_matches("sip:").to_string())
                }
            } else {
                None
            };
            (
                "call",
                target.clone(),
                username.clone(),
                auth_user.clone(),
                password.clone(),
                *hangup,
                play.clone(),
                record.clone(),
                *srtp,
                *webrtc,
                Some(*nack),
                Some(*jitter),
                *local,
                *total,
                *cps,
                is_register,
                reg_target,
                *cancel_prob,
                codecs.clone(),
                headers.clone(),
                csv_output.clone(),
                *csv_interval,
                from.clone(),
                addr.clone(),
                *audio_quality,
                *jump_warn_ms,
                dtmf_flows.clone(),
                reinvite_flows.clone(),
                info_flows.clone(),
            )
        }
        Commands::Wait {
            srtp,
            webrtc,
            nack,
            jitter,
            password,
            register,
            username,
            auth_user,
            local,
            codecs,
            audio_quality,
            headers,
            record,
            jump_warn_ms,
            ..
        } => {
            let is_register = register.is_some() || password.is_some();
            let reg_target = if let Some(r) = register {
                if r.is_empty() {
                    None
                } else {
                    Some(r.trim_start_matches("sip:").to_string())
                }
            } else {
                None
            };
            (
                "wait",
                None,
                username.clone(),
                auth_user.clone(),
                password.clone(),
                None,
                None,
                record.clone(),
                *srtp,
                *webrtc,
                Some(*nack),
                Some(*jitter),
                *local,
                1,
                1,
                is_register,
                reg_target,
                0,
                codecs.clone(),
                headers.clone(),
                None,
                5,
                None,
                None,
                *audio_quality,
                *jump_warn_ms,
                None,
                None,
                None,
            )
        }
        Commands::Options { target } => (
            "options",
            target.clone(),
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            None,
            false,
            1,
            1,
            false,
            None,
            0,
            None,
            None,
            None,
            5,
            None,
            None,
            false,
            DEFAULT_TS_JUMP_TOLERANCE_MS,
            None,
            None,
            None,
        ),
        Commands::Info { target } => (
            "info",
            target.clone(),
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            None,
            false,
            1,
            1,
            false,
            None,
            0,
            None,
            None,
            None,
            5,
            None,
            None,
            false,
            DEFAULT_TS_JUMP_TOLERANCE_MS,
            None,
            None,
            None,
        ),
        Commands::Serve { .. } => (
            "serve",
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            false,
            None,
            None,
            false,
            1,
            1,
            false,
            None,
            0,
            None,
            None,
            None,
            5,
            None,
            None,
            false,
            DEFAULT_TS_JUMP_TOLERANCE_MS,
            None,
            None,
            None,
        ),
    };

    if let Some(addr) = &addr_override {
        config.addr = Some(addr.clone());
    }

    let audio_quality_enabled = match &args.command {
        Commands::Call { audio_quality, .. } => *audio_quality,
        Commands::Wait { audio_quality, .. } => *audio_quality,
        _ => false,
    };

    let refer_reject_override: Option<u16> = match &args.command {
        Commands::Wait { refer_reject, .. } => *refer_reject,
        _ => None,
    };

    let refer_override: Option<(String, u64)> = match &args.command {
        Commands::Call {
            refer_to,
            refer_delay,
            ..
        } => refer_to.clone().map(|t| (t, *refer_delay)),
        _ => None,
    };

    let (update_interval_override, update_fatal_override) = match &args.command {
        Commands::Call {
            update_interval,
            update_fatal,
            ..
        } => (*update_interval, *update_fatal),
        _ => (None, false),
    };

    let mut handles = vec![];
    let mut abort_handles = vec![];
    // Hoist the global --ws-url patch BEFORE global_config is cloned: the
    // account loop used to patch config.ws_url after cloning the runner's
    // global_config, so wait/call runners never saw it and fell back to UDP
    // transport (wss:// targets silently dialled plain UDP to the resolved
    // domain). Account-level transport/transport_ws_url in a config file was
    // unaffected — only the CLI --ws-url path was broken.
    if let Some(ws_url) = &args.ws_url {
        config.ws_url = Some(ws_url.clone());
    }
    let global_config = config.clone();
    let shared_stats = Arc::new(CallStats::new());
    let cancel_token = CancellationToken::new();

    // Start CSV recorder if requested
    let _csv_handle = if let Some(ref csv_path) = csv_output_path {
        if command_name == "call" {
            let csv_recorder = Arc::new(CsvStatsRecorder::new(
                shared_stats.clone(),
                csv_path.clone(),
                csv_interval,
            ));
            println!("[*] CSV Output: {} (interval: {}s)", csv_path, csv_interval);
            Some(csv_recorder.spawn())
        } else {
            None
        }
    } else {
        None
    };

    if command_name == "call" {
        println!(
            "[*] Target:    {}",
            target_override.as_deref().unwrap_or("")
        );
        println!("[*] Rate:      {} CPS", cps);
        println!("[*] Duration:  {}s per call", hangup_override.unwrap_or(0));
        println!("[*] Press Ctrl+C to stop and see the report.\n");
    }

    for mut account in config.accounts {
        let global_config = global_config.clone();
        let target_override = target_override.clone();
        let caller_override = caller_override.clone();
        let auth_user_override = auth_user_override.clone();
        let password_override = password_override.clone();
        let play_file_override = play_file_override.clone();
        let record_override = record_override.clone();
        let stats = shared_stats.clone();

        if let Some(target) = &target_override {
            account.target = Some(target.clone());
        }

        if let Some(record) = &record_override {
            account.record = Some(record.clone());
        }

        if srtp_override {
            account.srtp_enabled = Some(true);
        }

        if webrtc_override || args.ws_url.is_some() {
            account.webrtc_enabled = Some(true);
        }

        // config.ws_url is patched once before the loop (see hoisted block);
        // keep this guard only for config-file runs where it may differ.

        if let Some(nack) = nack_override {
            account.nack_enabled = Some(nack);
        }

        if let Some(jb) = jitter_buffer_override {
            account.jitter_buffer_enabled = Some(jb);
        }

        if let Some(codecs) = &codecs_override {
            account.codecs = Some(codecs.clone() as Vec<String>);
        }

        if let Some(headers) = &headers_override {
            account.headers = Some(headers.clone() as Vec<String>);
        }

        if audio_quality_enabled {
            account.audio_quality = Some(sipbot::audio_quality::AudioQualityConfig {
                enabled: true,
                ..Default::default()
            });
        }

        if let Some(play_file) = &play_file_override {
            account.answer = Some(sipbot::config::AnswerConfig::Play {
                wav_file: play_file.clone(),
            });
        } else if local_override {
            account.answer = Some(sipbot::config::AnswerConfig::Local);
        } else if cps == 1 && command_name == "call" {
            account.answer = Some(sipbot::config::AnswerConfig::Local);
        }

        if cancel_prob_override > 0 {
            account.cancel_prob = cancel_prob_override;
        }

        if let Some(hangup) = hangup_override {
            if let Some(ref mut h) = account.hangup {
                h.after_secs = Some(hangup);
            } else {
                account.hangup = Some(sipbot::config::HangupConfig {
                    code: 0,
                    after_secs: Some(hangup),
                    mode: None,
                });
            }
        }

        if let Some(caller) = &caller_override {
            if caller.starts_with("sip:") {
                if let Ok(uri) = rsipstack::rsip::Uri::try_from(caller.as_str()) {
                    if let Some(user) = uri.user() {
                        account.username = user.to_string();
                    }
                    let host = uri.host_with_port.to_string();
                    account.domain = host;
                }
            } else {
                account.username = caller.clone();
            }
        }

        if let Some(from) = &from_override {
            account.from_user = Some(from.clone());
        }

        if let Some(auth_user) = &auth_user_override {
            account.auth_username = Some(auth_user.clone());
        }

        if let Some(password) = &password_override {
            account.password = Some(password.clone());
        }

        info!(
            "[{}] Final account config: username={}, domain={}",
            account.username, account.username, account.domain
        );

        if register_override {
            account.register = Some(true);
        }

        if let Some(proxy) = &proxy_override {
            let stripped = proxy.strip_prefix("sip:").unwrap_or(proxy);
            account.proxy = Some(stripped.to_string());
        }

        // Strip sip: prefix from domain if present
        account.domain = account
            .domain
            .strip_prefix("sip:")
            .unwrap_or(&account.domain)
            .to_string();

        if let Some(dtmf_flows) = &dtmf_flows_override {
            account.dtmf_flows = Some(dtmf_flows.clone());
        }

        account.ts_jump_tolerance_ms = jump_warn_ms_override;

        if let Some(reinvite_flows) = &reinvite_flows_override {
            account.reinvite_flows = Some(reinvite_flows.clone());
        }

        if let Some(info_flows) = &info_flows_override {
            account.info_flows = Some(info_flows.clone());
        }

        if let Some(secs) = update_interval_override {
            account.update_interval_secs = Some(secs);
        }
        if update_fatal_override {
            account.update_fatal = true;
        }

        if let Some(code) = refer_reject_override {
            account.refer_reject = Some(code);
        }

        if let Some((ref target, delay)) = refer_override {
            account.refer_to = Some(target.clone());
            account.refer_delay_secs = Some(delay);
        }

        let verbose = args.verbose;
        let token = cancel_token.clone();
        let mut bot = sip::SipBot::new(account, global_config, stats, verbose, token);
        let dtmf_session = if command_name == "call" && total_calls == 1 {
            Some(bot.current_media_session.clone())
        } else {
            None
        };
        let handle = tokio::spawn(async move {
            match command_name {
                "call" => {
                    if let Err(e) = bot.run_call(total_calls, cps).await {
                        error!("Bot call error: {:?}", e);
                    }
                }
                "wait" => {
                    if let Err(e) = bot.run_wait().await {
                        error!("Bot wait error: {:?}", e);
                    }
                }
                "options" => {
                    if let Err(e) = bot.run_options(target_override).await {
                        error!("Bot options error: {:?}", e);
                    }
                }
                "info" => {
                    if let Err(e) = bot.run_info(target_override).await {
                        error!("Bot info error: {:?}", e);
                    }
                }
                _ => {}
            }
        });
        abort_handles.push(handle.abort_handle());

        if let Some(session) = dtmf_session {
            tokio::spawn(async move {
                use tokio::io::AsyncBufReadExt;
                let mut stdin = tokio::io::BufReader::new(tokio::io::stdin()).lines();
                info!(
                    "[DTMF] Single call mode: type digits (0-9,*,#,A-D) to send DTMF, 'q' to quit"
                );
                while let Ok(Some(line)) = stdin.next_line().await {
                    for ch in line.chars() {
                        if ch == 'q' || ch == 'Q' {
                            return;
                        }
                        let guard = session.lock().await;
                        if let Some(ref media) = *guard {
                            let _: Result<(), anyhow::Error> = media.send_dtmf(ch).await;
                        }
                    }
                }
            });
        }

        handles.push(handle);
    }

    let all_bots = join_all(handles);
    tokio::pin!(all_bots);

    tokio::select! {
        _ = &mut all_bots => {
            info!("All bots finished.");
            shared_stats.print_summary();

            if let Some(ref csv_path) = csv_output_path {
                let summary_path = if csv_path.ends_with(".csv") {
                    csv_path.replace(".csv", "_summary.txt")
                } else {
                    format!("{}_summary.txt", csv_path)
                };
                if let Err(e) = write_final_summary(&shared_stats, &summary_path).await {
                    error!("Failed to write final summary: {}", e);
                }
            }

            // Force exit to avoid lingering spawned tasks (e.g. DTMF stdin reader)
            // blocking runtime shutdown and the orphaned tokio SIGINT handler
            // swallowing subsequent Ctrl-C presses.
            std::process::exit(0);
        }
        _ = tokio::signal::ctrl_c() => {
            println!("\n[!] Ctrl+C received, shutting down...");
            info!("Cancelled, hanging up active calls...");
            cancel_token.cancel();
            for handle in &abort_handles {
                handle.abort();
            }
            warn!("Forced shutdown: aborted running bot tasks.");

            if shared_stats.current() > 0 {
                tracing::warn!(
                    "Exiting with {} active calls still tracked in stats (should be 0). This may happen if some calls did not hang up gracefully or tasks were dropped.",
                    shared_stats.current()
                );
            } else {
                info!("All active calls cleared.");
            }

            shared_stats.print_summary();
            std::process::exit(130);
        }
    }
}
