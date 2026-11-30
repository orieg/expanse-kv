//! End-to-end TCP integration tests for `expanse-kv` (`docs/PRD.md` §7 Phase 3).

use std::sync::atomic::{AtomicU64, Ordering};

use expanse_kv::config::ServerConfig;
use expanse_kv::server::RunningServer;
use expanse_kv_core::resp::{
    ParseStatus, RespFrame, encode_array_header, encode_bulk_string, parse_frame,
};
use expanse_kv_persist::aof::FsyncPolicy;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

fn encode_cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_array_header(args.len(), &mut out);
    for a in args {
        encode_bulk_string(a, &mut out);
    }
    out
}

async fn send_and_recv(stream: &mut TcpStream, cmd: &[&[u8]]) -> Vec<u8> {
    let wire = encode_cmd(cmd);
    stream.write_all(&wire).await.unwrap();
    read_one_frame_raw(stream).await
}

async fn read_one_frame_raw(stream: &mut TcpStream) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).await.unwrap();
        assert!(n > 0, "unexpected EOF while reading RESP frame");
        buf.extend_from_slice(&chunk[..n]);
        if let Ok(ParseStatus::Complete { consumed, .. }) = parse_frame(&buf) {
            return buf[..consumed].to_vec();
        }
    }
}

fn build_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn tcp_pipelining_strings_hashes_zsets_bitmaps_and_scan() {
    let rt = build_rt();
    rt.block_on(async {
        let cfg = ServerConfig {
            port: 0,
            metrics_port: Some(0),
            ..ServerConfig::default()
        };
        let server = RunningServer::bind(&cfg).await.unwrap();
        let addr = server.local_addr();
        let metrics_addr = server.metrics_addr().unwrap();
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move { server.serve(rx).await });

        let mut client = TcpStream::connect(addr).await.unwrap();

        // Pipeline 6 commands in a single TCP write
        let mut pipe = Vec::new();
        pipe.extend_from_slice(&encode_cmd(&[b"PING"]));
        pipe.extend_from_slice(&encode_cmd(&[b"SET", b"org:1:a", b"hello"]));
        pipe.extend_from_slice(&encode_cmd(&[b"GET", b"org:1:a"]));
        pipe.extend_from_slice(&encode_cmd(&[b"INCRBY", b"counter", b"41"]));
        pipe.extend_from_slice(&encode_cmd(&[b"INCR", b"counter"]));
        pipe.extend_from_slice(&encode_cmd(&[
            b"HSET", b"user:1", b"name", b"ada", b"role", b"eng",
        ]));
        client.write_all(&pipe).await.unwrap();

        let mut resp_buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let mut frames_count = 0usize;
        while frames_count < 6 {
            let n = client.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            resp_buf.extend_from_slice(&chunk[..n]);
            let mut off = 0;
            let mut count = 0;
            while let Ok(ParseStatus::Complete { consumed, .. }) = parse_frame(&resp_buf[off..]) {
                off += consumed;
                count += 1;
            }
            frames_count = count;
        }

        let mut off = 0;
        let expected = [
            RespFrame::SimpleString(b"PONG"),
            RespFrame::SimpleString(b"OK"),
            RespFrame::BulkString(b"hello"),
            RespFrame::Integer(41),
            RespFrame::Integer(42),
            RespFrame::Integer(2),
        ];
        for exp in &expected {
            let ParseStatus::Complete { frame, consumed } = parse_frame(&resp_buf[off..]).unwrap()
            else {
                panic!("incomplete frame");
            };
            assert_eq!(&frame, exp);
            off += consumed;
        }

        // ZSet + ZRANGE BYSCORE REV WITHSCORES
        let r = send_and_recv(
            &mut client,
            &[
                b"ZADD", b"scores", b"10.5", b"alice", b"25.0", b"bob", b"5.0", b"carol",
            ],
        )
        .await;
        assert_eq!(r, b":3\r\n");

        let r = send_and_recv(
            &mut client,
            &[
                b"ZRANGE",
                b"scores",
                b"25",
                b"10",
                b"BYSCORE",
                b"REV",
                b"WITHSCORES",
            ],
        )
        .await;
        let ParseStatus::Complete { frame, .. } = parse_frame(&r).unwrap() else {
            panic!("incomplete zrange");
        };
        assert_eq!(
            frame,
            RespFrame::Array(vec![
                RespFrame::BulkString(b"bob"),
                RespFrame::BulkString(b"25"),
                RespFrame::BulkString(b"alice"),
                RespFrame::BulkString(b"10.5"),
            ])
        );

        // Bitmap
        assert_eq!(
            send_and_recv(&mut client, &[b"SETBIT", b"bmp", b"100000", b"1"]).await,
            b":0\r\n"
        );
        assert_eq!(
            send_and_recv(&mut client, &[b"GETBIT", b"bmp", b"100000"]).await,
            b":1\r\n"
        );
        assert_eq!(
            send_and_recv(&mut client, &[b"BITCOUNT", b"bmp"]).await,
            b":1\r\n"
        );

        // SCAN MATCH org:1:*
        assert_eq!(
            send_and_recv(&mut client, &[b"SET", b"org:1:b", b"world"]).await,
            b"+OK\r\n"
        );
        let scan_raw = send_and_recv(
            &mut client,
            &[b"SCAN", b"0", b"MATCH", b"org:1:*", b"COUNT", b"10"],
        )
        .await;
        let ParseStatus::Complete {
            frame: scan_frame, ..
        } = parse_frame(&scan_raw).unwrap()
        else {
            panic!("incomplete scan");
        };
        assert_eq!(
            scan_frame,
            RespFrame::Array(vec![
                RespFrame::BulkString(b"0"),
                RespFrame::Array(vec![
                    RespFrame::BulkString(b"org:1:a"),
                    RespFrame::BulkString(b"org:1:b"),
                ]),
            ])
        );

        // Prometheus /metrics HTTP check
        let mut m_stream = TcpStream::connect(metrics_addr).await.unwrap();
        m_stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut m_resp = String::new();
        m_stream.read_to_string(&mut m_resp).await.unwrap();
        assert!(m_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(m_resp.contains("expanse_kv_commands_total"));
        assert!(m_resp.contains("expanse_kv_keys "));

        tx.send(true).unwrap();
        handle.await.unwrap().unwrap();
    });
}

#[test]
fn tcp_resp3_multi_exec_and_auth() {
    let rt = build_rt();
    rt.block_on(async {
        let cfg = ServerConfig {
            port: 0,
            requirepass: Some("s3cr3t".to_string()),
            ..ServerConfig::default()
        };
        let server = RunningServer::bind(&cfg).await.unwrap();
        let addr = server.local_addr();
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move { server.serve(rx).await });

        let mut client = TcpStream::connect(addr).await.unwrap();

        // Unauthenticated GET must fail with NOAUTH
        let r = send_and_recv(&mut client, &[b"GET", b"k"]).await;
        assert!(r.starts_with(b"-NOAUTH"));

        // Wrong password fails
        let r = send_and_recv(&mut client, &[b"AUTH", b"wrong"]).await;
        assert!(r.starts_with(b"-WRONGPASS"));

        // HELLO 3 AUTH default s3cr3t authenticates and switches to RESP3
        let r = send_and_recv(
            &mut client,
            &[b"HELLO", b"3", b"AUTH", b"default", b"s3cr3t"],
        )
        .await;
        assert!(r.starts_with(b"%4\r\n"));

        // RESP3 null is `_\r\n`
        assert_eq!(
            send_and_recv(&mut client, &[b"GET", b"missing"]).await,
            b"_\r\n"
        );

        // MULTI / EXEC
        assert_eq!(send_and_recv(&mut client, &[b"MULTI"]).await, b"+OK\r\n");
        assert_eq!(
            send_and_recv(&mut client, &[b"SET", b"tx:k", b"10"]).await,
            b"+QUEUED\r\n"
        );
        assert_eq!(
            send_and_recv(&mut client, &[b"INCR", b"tx:k"]).await,
            b"+QUEUED\r\n"
        );
        assert_eq!(
            send_and_recv(&mut client, &[b"GET", b"tx:k"]).await,
            b"+QUEUED\r\n"
        );
        let exec_raw = send_and_recv(&mut client, &[b"EXEC"]).await;
        let ParseStatus::Complete { frame, .. } = parse_frame(&exec_raw).unwrap() else {
            panic!("incomplete exec");
        };
        assert_eq!(
            frame,
            RespFrame::Array(vec![
                RespFrame::SimpleString(b"OK"),
                RespFrame::Integer(11),
                RespFrame::BulkString(b"11"),
            ])
        );

        // DISCARD clears queued ops
        assert_eq!(send_and_recv(&mut client, &[b"MULTI"]).await, b"+OK\r\n");
        assert_eq!(
            send_and_recv(&mut client, &[b"SET", b"tx:k", b"999"]).await,
            b"+QUEUED\r\n"
        );
        assert_eq!(send_and_recv(&mut client, &[b"DISCARD"]).await, b"+OK\r\n");
        assert_eq!(
            send_and_recv(&mut client, &[b"GET", b"tx:k"]).await,
            b"$2\r\n11\r\n"
        );

        tx.send(true).unwrap();
        handle.await.unwrap().unwrap();
    });
}

#[test]
fn tcp_aof_restart_recovery() {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let aof_path = std::env::temp_dir().join(format!(
        "expanse-kv-server-aof-{}-{id}.aof",
        std::process::id()
    ));

    let rt = build_rt();
    rt.block_on(async {
        // First server lifetime: write data with fsync=always, then shut down.
        {
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut c = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut c, &[b"SET", b"persist:k", b"v1"]).await,
                b"+OK\r\n"
            );
            assert_eq!(
                send_and_recv(&mut c, &[b"HSET", b"persist:h", b"f", b"hv"]).await,
                b":1\r\n"
            );
            assert_eq!(
                send_and_recv(&mut c, &[b"ZADD", b"persist:z", b"42.5", b"m"]).await,
                b":1\r\n"
            );
            assert_eq!(
                send_and_recv(&mut c, &[b"SETBIT", b"persist:b", b"77", b"1"]).await,
                b":0\r\n"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }

        // Second server lifetime: replay AOF and verify every key is restored.
        {
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut c = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut c, &[b"GET", b"persist:k"]).await,
                b"$2\r\nv1\r\n"
            );
            assert_eq!(
                send_and_recv(&mut c, &[b"HGET", b"persist:h", b"f"]).await,
                b"$2\r\nhv\r\n"
            );
            assert_eq!(
                send_and_recv(&mut c, &[b"ZSCORE", b"persist:z", b"m"]).await,
                b"$4\r\n42.5\r\n"
            );
            assert_eq!(
                send_and_recv(&mut c, &[b"GETBIT", b"persist:b", b"77"]).await,
                b":1\r\n"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }
    });

    std::fs::remove_file(&aof_path).unwrap();
}

#[test]
fn tls13_handshake_and_resp_roundtrip() {
    use rustls::RootCertStore;
    use rustls_pki_types::pem::PemObject;
    use rustls_pki_types::{CertificateDer, ServerName};
    use std::process::Command;
    use std::sync::Arc;
    use tokio_rustls::TlsConnector;

    let tmp_dir = std::env::temp_dir().join(format!("expanse-kv-tls-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let ca_key = tmp_dir.join("ca.key");
    let ca_cert = tmp_dir.join("ca.pem");
    let cert_path = tmp_dir.join("cert.pem");
    let key_path = tmp_dir.join("key.pem");
    let csr_path = tmp_dir.join("server.csr");
    let ext_path = tmp_dir.join("ext.cnf");

    std::fs::write(
        &ext_path,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();

    // Generate ephemeral test CA and leaf certificate via openssl (no private keys in repo).
    let s1 = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "ed25519",
            "-nodes",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_cert.to_str().unwrap(),
            "-days",
            "1",
            "-subj",
            "/CN=expanse-kv-test-ca",
        ])
        .status()
        .expect("run openssl for CA cert");
    assert!(s1.success(), "openssl CA generation failed");

    let s2 = Command::new("openssl")
        .args([
            "req",
            "-newkey",
            "ed25519",
            "-nodes",
            "-keyout",
            key_path.to_str().unwrap(),
            "-out",
            csr_path.to_str().unwrap(),
            "-subj",
            "/CN=localhost",
        ])
        .status()
        .expect("run openssl for leaf CSR");
    assert!(s2.success(), "openssl CSR generation failed");

    let s3 = Command::new("openssl")
        .args([
            "x509",
            "-req",
            "-in",
            csr_path.to_str().unwrap(),
            "-CA",
            ca_cert.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            cert_path.to_str().unwrap(),
            "-days",
            "1",
            "-extfile",
            ext_path.to_str().unwrap(),
        ])
        .status()
        .expect("run openssl to sign leaf cert");
    assert!(s3.success(), "openssl leaf signing failed");

    let rt = build_rt();
    rt.block_on(async {
        let cfg = ServerConfig {
            port: 0,
            tls_cert: Some(cert_path.clone()),
            tls_key: Some(key_path.clone()),
            ..ServerConfig::default()
        };
        let server = RunningServer::bind(&cfg).await.unwrap();
        let addr = server.local_addr();
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move { server.serve(rx).await });

        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(&ca_cert).unwrap() {
            roots.add(cert.unwrap()).unwrap();
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client_cfg = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_cfg));

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();

        // Confirm negotiated protocol is TLS 1.3.
        assert_eq!(
            tls.get_ref().1.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3)
        );

        // Execute PING, SET, GET over TLS 1.3.
        tls.write_all(&encode_cmd(&[b"PING"])).await.unwrap();
        let mut buf = [0u8; 64];
        let n = tls.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"+PONG\r\n");

        tls.write_all(&encode_cmd(&[b"SET", b"tls:key", b"encrypted"]))
            .await
            .unwrap();
        let n = tls.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"+OK\r\n");

        tls.write_all(&encode_cmd(&[b"GET", b"tls:key"]))
            .await
            .unwrap();
        let n = tls.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"$9\r\nencrypted\r\n");

        tx.send(true).unwrap();
        handle.await.unwrap().unwrap();
    });

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn tcp_snapshot_save_restart_bgrewriteaof_and_zrange_bylex() {
    let tmp_dir = std::env::temp_dir().join(format!("expanse-kv-snap-test-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let snap_path = tmp_dir.join("dump.ekvs");
    let aof_path = tmp_dir.join("appendonly.aof");

    let rt = build_rt();
    rt.block_on(async {
        // 1. Populate all 4 types, test ZRANGE BYLEX, SAVE snapshot, and BGREWRITEAOF.
        {
            let cfg = ServerConfig {
                port: 0,
                snapshot_path: Some(snap_path.clone()),
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut client, &[b"SET", b"s:1", b"hello"]).await,
                b"+OK\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"HSET", b"h:1", b"f1", b"v1", b"f2", b"v2"]).await,
                b":2\r\n"
            );
            assert_eq!(
                send_and_recv(
                    &mut client,
                    &[
                        b"ZADD", b"z:lex", b"0", b"alpha", b"0", b"beta", b"0", b"gamma", b"0",
                        b"delta"
                    ]
                )
                .await,
                b":4\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"SETBIT", b"bm:1", b"1000000", b"1"]).await,
                b":0\r\n"
            );

            // ZRANGE BYLEX (inclusive/exclusive bounds + REV)
            let lex_raw = send_and_recv(
                &mut client,
                &[b"ZRANGE", b"z:lex", b"[beta", b"(gamma", b"BYLEX"],
            )
            .await;
            let ParseStatus::Complete { frame, .. } = parse_frame(&lex_raw).unwrap() else {
                panic!("incomplete ZRANGE BYLEX");
            };
            assert_eq!(
                frame,
                RespFrame::Array(vec![
                    RespFrame::BulkString(b"beta"),
                    RespFrame::BulkString(b"delta"),
                ])
            );

            // SAVE snapshot & BGREWRITEAOF
            assert_eq!(send_and_recv(&mut client, &[b"SAVE"]).await, b"+OK\r\n");
            assert!(snap_path.exists());
            let rw = send_and_recv(&mut client, &[b"BGREWRITEAOF"]).await;
            assert!(rw.starts_with(b"+Background append only file rewriting started"));

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }

        // 2. Restart from snapshot ONLY (no AOF) and verify all 4 types recovered.
        {
            let cfg = ServerConfig {
                port: 0,
                snapshot_path: Some(snap_path.clone()),
                aof_path: None,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut client, &[b"GET", b"s:1"]).await,
                b"$5\r\nhello\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"HGET", b"h:1", b"f2"]).await,
                b"$2\r\nv2\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"ZCARD", b"z:lex"]).await,
                b":4\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"GETBIT", b"bm:1", b"1000000"]).await,
                b":1\r\n"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }

        // 3. Restart from rewritten AOF ONLY (no snapshot) and verify all 4 types recovered.
        {
            let cfg = ServerConfig {
                port: 0,
                snapshot_path: None,
                aof_path: Some(aof_path.clone()),
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut client, &[b"GET", b"s:1"]).await,
                b"$5\r\nhello\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"HGET", b"h:1", b"f1"]).await,
                b"$2\r\nv1\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"ZCARD", b"z:lex"]).await,
                b":4\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"BITCOUNT", b"bm:1"]).await,
                b":1\r\n"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }
    });

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn peer_review_batch1_regressions_scan_count_aof_snap_buffer_and_crlf() {
    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-batch1-test-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let snap_path = tmp_dir.join("dump.ekvs");
    let aof_path = tmp_dir.join("appendonly.aof");

    let rt = build_rt();
    rt.block_on(async {
        // 1. P0 #1 (SCAN COUNT DoS) + P0 #2 (Snapshot+AOF double-apply) + P2 (CRLF injection)
        {
            let cfg = ServerConfig {
                port: 0,
                snapshot_path: Some(snap_path.clone()),
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut client, &[b"INCR", b"ctr"]).await,
                b":1\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"INCR", b"ctr"]).await,
                b":2\r\n"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"INCR", b"ctr"]).await,
                b":3\r\n"
            );

            // P0 #1: huge COUNT must not abort or panic
            let scan_huge = send_and_recv(
                &mut client,
                &[b"SCAN", b"0", b"COUNT", b"100000000000000000"],
            )
            .await;
            assert!(scan_huge.starts_with(b"*2\r\n"));
            let scan_max = send_and_recv(
                &mut client,
                &[b"SCAN", b"0", b"COUNT", b"18446744073709551615"],
            )
            .await;
            assert!(scan_max.starts_with(b"*2\r\n"));

            // P2: CRLF in unknown command name must not inject a second RESP reply
            let crlf_reply = send_and_recv(&mut client, &[b"BAD\r\n+INJECTED"]).await;
            assert!(crlf_reply.starts_with(b"-ERR unknown command"));
            assert_eq!(
                crlf_reply.windows(2).filter(|w| *w == b"\r\n").count(),
                1,
                "CRLF injection produced multiple lines: {:?}",
                String::from_utf8_lossy(&crlf_reply)
            );

            // Save snapshot while AOF is also enabled
            assert_eq!(send_and_recv(&mut client, &[b"SAVE"]).await, b"+OK\r\n");

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }

        // 2. Restart with BOTH snapshot and AOF configured: ctr MUST be 3 (never 6!)
        {
            let cfg = ServerConfig {
                port: 0,
                snapshot_path: Some(snap_path.clone()),
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut client, &[b"GET", b"ctr"]).await,
                b"$1\r\n3\r\n"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }

        // 3. P0 #3: inflated bulk length mid-AOF must fail loud instead of silently truncating
        {
            let mut raw = Vec::new();
            raw.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n");
            raw.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$99999\r\n2\r\n");
            raw.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$1\r\nc\r\n$1\r\n3\r\n");
            let bad_aof = tmp_dir.join("corrupt.aof");
            std::fs::write(&bad_aof, &raw).unwrap();
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(bad_aof.clone()),
                ..ServerConfig::default()
            };
            let err = RunningServer::bind(&cfg).await;
            assert!(
                err.is_err(),
                "corrupt mid-AOF bulk length must fail startup"
            );
            assert_eq!(
                std::fs::metadata(&bad_aof).unwrap().len(),
                raw.len() as u64,
                "corrupt AOF must not be silently truncated"
            );
        }

        // 4. P1 #9: pre-auth query buffer cap rejects oversized unauthenticated payloads
        {
            let cfg = ServerConfig {
                port: 0,
                requirepass: Some("secret".to_string()),
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            let huge = vec![b'A'; 80 * 1024];
            client.write_all(&huge).await.unwrap();
            let mut reply = vec![0u8; 256];
            let n = client.read(&mut reply).await.unwrap();
            assert!(
                reply[..n].starts_with(b"-ERR max query buffer exceeded"),
                "unexpected pre-auth reply: {:?}",
                String::from_utf8_lossy(&reply[..n])
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }
    });

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn peer_review_batch2_exec_isolation_and_absolute_aof_ttl() {
    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-batch2-test-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let aof_path = tmp_dir.join("ttl.aof");

    let rt = build_rt();
    rt.block_on(async {
        // 1. P1 #8 (MULTI/EXEC isolation) + P1 #11 (absolute AOF TTL rewrite)
        {
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut w_client = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut w_client, &[b"SET", b"a", b"0"]).await,
                b"+OK\r\n"
            );
            assert_eq!(
                send_and_recv(&mut w_client, &[b"SET", b"b", b"0"]).await,
                b"+OK\r\n"
            );
            // Set a short relative PX TTL that must be logged as absolute PXAT.
            assert_eq!(
                send_and_recv(
                    &mut w_client,
                    &[b"SET", b"ephemeral", b"gone", b"PX", b"120"]
                )
                .await,
                b"+OK\r\n"
            );

            // Spawn concurrent MGET reader while MULTI/EXEC updates a & b together.
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let r_stop = std::sync::Arc::clone(&stop);
            let reader_task = tokio::spawn(async move {
                let mut r_client = TcpStream::connect(addr).await.unwrap();
                let mut torn = 0usize;
                while !r_stop.load(Ordering::Acquire) {
                    let raw = send_and_recv(&mut r_client, &[b"MGET", b"a", b"b"]).await;
                    let ParseStatus::Complete {
                        frame: RespFrame::Array(items),
                        ..
                    } = parse_frame(&raw).unwrap()
                    else {
                        panic!("unexpected MGET reply");
                    };
                    if items[0] != items[1] {
                        torn += 1;
                    }
                }
                torn
            });

            for i in 1..=200u32 {
                let val = i.to_string();
                assert_eq!(send_and_recv(&mut w_client, &[b"MULTI"]).await, b"+OK\r\n");
                assert_eq!(
                    send_and_recv(&mut w_client, &[b"SET", b"a", val.as_bytes()]).await,
                    b"+QUEUED\r\n"
                );
                assert_eq!(
                    send_and_recv(&mut w_client, &[b"SET", b"b", val.as_bytes()]).await,
                    b"+QUEUED\r\n"
                );
                let exec_raw = send_and_recv(&mut w_client, &[b"EXEC"]).await;
                assert!(exec_raw.starts_with(b"*2\r\n"));
            }
            stop.store(true, Ordering::Release);
            let torn = reader_task.await.unwrap();
            assert_eq!(
                torn, 0,
                "concurrent MGET must never see partial MULTI/EXEC state"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }

        // Verify the AOF on disk rewrote relative `PX` into absolute `PXAT` (no `$2\r\nPX\r\n`).
        let aof_bytes = std::fs::read(&aof_path).unwrap();
        assert!(
            aof_bytes.windows(4).any(|w| w == b"PXAT"),
            "AOF must rewrite relative PX to absolute PXAT"
        );
        assert!(
            !aof_bytes.windows(8).any(|w| w == b"$2\r\nPX\r\n"),
            "AOF must not log relative PX verbatim"
        );

        // Append an already-expired absolute PXAT entry to verify expired keys do not resurrect on replay.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&aof_path)
                .unwrap();
            f.write_all(
                b"*5\r\n$3\r\nSET\r\n$7\r\nexpired\r\n$4\r\ngone\r\n$4\r\nPXAT\r\n$4\r\n1000\r\n",
            )
            .unwrap();
        }
        {
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            assert_eq!(
                send_and_recv(&mut client, &[b"GET", b"expired"]).await,
                b"$-1\r\n",
                "expired absolute-TTL key must not resurrect after AOF restart"
            );
            assert_eq!(
                send_and_recv(&mut client, &[b"GET", b"a"]).await,
                b"$3\r\n200\r\n"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        }
    });

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn peer_review_tx_gate_no_deadlock_under_exec_mget_mset_and_ping() {
    let rt = build_rt();
    rt.block_on(async {
        let cfg = ServerConfig {
            port: 0,
            ..ServerConfig::default()
        };
        let server = RunningServer::bind(&cfg).await.unwrap();
        let addr = server.local_addr();
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move { server.serve(rx).await });

        let mut init = TcpStream::connect(addr).await.unwrap();
        assert_eq!(
            send_and_recv(&mut init, &[b"SET", b"a", b"0"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            send_and_recv(&mut init, &[b"SET", b"b", b"0"]).await,
            b"+OK\r\n"
        );

        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

        // Task 1: continuous pipelined MGET a b (previously deadlocked on re-entrant read)
        let s1 = std::sync::Arc::clone(&stop);
        let mget_task = tokio::spawn(async move {
            let mut c = TcpStream::connect(addr).await.unwrap();
            let mut pipe = Vec::new();
            for _ in 0..8 {
                pipe.extend_from_slice(&encode_cmd(&[b"MGET", b"a", b"b"]));
            }
            let mut torn = 0usize;
            while !s1.load(Ordering::Acquire) {
                c.write_all(&pipe).await.unwrap();
                let mut got = 0usize;
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while got < 8 {
                    let n = c.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&chunk[..n]);
                    let mut off = 0;
                    while off < buf.len() && got < 8 {
                        if let Ok(ParseStatus::Complete { frame, consumed }) =
                            parse_frame(&buf[off..])
                        {
                            if let RespFrame::Array(items) = frame
                                && items[0] != items[1]
                            {
                                torn += 1;
                            }
                            off += consumed;
                            got += 1;
                        } else {
                            break;
                        }
                    }
                    buf.drain(..off);
                }
            }
            torn
        });

        // Task 2: continuous MSET a v b v (previously self-deadlocked on write-under-read)
        let s2 = std::sync::Arc::clone(&stop);
        let mset_task = tokio::spawn(async move {
            let mut c = TcpStream::connect(addr).await.unwrap();
            let mut i = 10_000u32;
            while !s2.load(Ordering::Acquire) {
                let v = i.to_string();
                let r =
                    send_and_recv(&mut c, &[b"MSET", b"a", v.as_bytes(), b"b", v.as_bytes()]).await;
                assert_eq!(r, b"+OK\r\n");
                i += 1;
            }
        });

        // Main task: 300 MULTI/SET a/SET b/EXEC transactions + fresh PING connections
        let mut exec_client = TcpStream::connect(addr).await.unwrap();
        for i in 1..=300u32 {
            let v = i.to_string();
            assert_eq!(
                send_and_recv(&mut exec_client, &[b"MULTI"]).await,
                b"+OK\r\n"
            );
            assert_eq!(
                send_and_recv(&mut exec_client, &[b"SET", b"a", v.as_bytes()]).await,
                b"+QUEUED\r\n"
            );
            assert_eq!(
                send_and_recv(&mut exec_client, &[b"SET", b"b", v.as_bytes()]).await,
                b"+QUEUED\r\n"
            );
            let er = send_and_recv(&mut exec_client, &[b"EXEC"]).await;
            assert!(er.starts_with(b"*2\r\n"));
            if i % 50 == 0 {
                let mut ping_c = TcpStream::connect(addr).await.unwrap();
                assert_eq!(send_and_recv(&mut ping_c, &[b"PING"]).await, b"+PONG\r\n");
            }
        }

        stop.store(true, Ordering::Release);
        let torn = mget_task.await.unwrap();
        mset_task.await.unwrap();
        assert_eq!(
            torn, 0,
            "pipelined MGET must never observe torn EXEC/MSET state"
        );

        tx.send(true).unwrap();
        handle.await.unwrap().unwrap();
    });
}

#[test]
fn peer_review_exec_vs_plain_get_zero_torn_reads() {
    let rt = build_rt();
    rt.block_on(async {
        let cfg = ServerConfig {
            port: 0,
            ..ServerConfig::default()
        };
        let server = RunningServer::bind(&cfg).await.unwrap();
        let addr = server.local_addr();
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move { server.serve(rx).await });

        let mut init = TcpStream::connect(addr).await.unwrap();
        assert_eq!(
            send_and_recv(&mut init, &[b"SET", b"cnt", b"0"]).await,
            b"+OK\r\n"
        );

        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..2 {
            let s = std::sync::Arc::clone(&stop);
            readers.push(tokio::spawn(async move {
                let mut c = TcpStream::connect(addr).await.unwrap();
                let mut pipe = Vec::new();
                for _ in 0..16 {
                    pipe.extend_from_slice(&encode_cmd(&[b"GET", b"cnt"]));
                }
                let mut total = 0usize;
                let mut odd = 0usize;
                while !s.load(Ordering::Acquire) {
                    c.write_all(&pipe).await.unwrap();
                    let mut got = 0usize;
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    while got < 16 {
                        let n = c.read(&mut chunk).await.unwrap();
                        assert!(n > 0);
                        buf.extend_from_slice(&chunk[..n]);
                        let mut off = 0;
                        while off < buf.len() && got < 16 {
                            if let Ok(ParseStatus::Complete { frame, consumed }) =
                                parse_frame(&buf[off..])
                            {
                                if let RespFrame::BulkString(b) = frame {
                                    let v: i64 = std::str::from_utf8(b).unwrap().parse().unwrap();
                                    if v % 2 != 0 {
                                        odd += 1;
                                    }
                                    total += 1;
                                }
                                off += consumed;
                                got += 1;
                            } else {
                                break;
                            }
                        }
                        buf.drain(..off);
                    }
                }
                (total, odd)
            }));
        }

        let mut exec_c = TcpStream::connect(addr).await.unwrap();
        for _ in 0..500 {
            assert_eq!(send_and_recv(&mut exec_c, &[b"MULTI"]).await, b"+OK\r\n");
            assert_eq!(
                send_and_recv(&mut exec_c, &[b"INCR", b"cnt"]).await,
                b"+QUEUED\r\n"
            );
            assert_eq!(
                send_and_recv(&mut exec_c, &[b"INCR", b"cnt"]).await,
                b"+QUEUED\r\n"
            );
            let er = send_and_recv(&mut exec_c, &[b"EXEC"]).await;
            assert!(er.starts_with(b"*2\r\n"));
        }

        stop.store(true, Ordering::Release);
        let mut total_reads = 0usize;
        let mut total_odd = 0usize;
        for r in readers {
            let (t, o) = r.await.unwrap();
            total_reads += t;
            total_odd += o;
        }
        assert!(total_reads > 1000, "expected >1000 GETs, got {total_reads}");
        assert_eq!(
            total_odd, 0,
            "plain GET observed {total_odd} torn mid-EXEC odd values out of {total_reads} reads"
        );

        tx.send(true).unwrap();
        handle.await.unwrap().unwrap();
    });
}

#[test]
fn peer_review_bgrewriteaof_vs_concurrent_incr_exact_replay() {
    let rt = build_rt();
    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-bgrewrite-incr-{}", std::process::id()));
    if tmp_dir.exists() {
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }
    std::fs::create_dir_all(&tmp_dir).unwrap();

    for round in 0..4 {
        let aof_path = tmp_dir.join(format!("round-{round}.aof"));
        let expected: i64 = rt.block_on(async {
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::No,
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut writers = Vec::new();
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            for _ in 0..4 {
                let s = std::sync::Arc::clone(&stop);
                writers.push(tokio::spawn(async move {
                    let mut c = TcpStream::connect(addr).await.unwrap();
                    let mut pipe = Vec::new();
                    for _ in 0..8 {
                        pipe.extend_from_slice(&encode_cmd(&[b"INCR", b"k"]));
                    }
                    let mut total = 0i64;
                    while !s.load(Ordering::Acquire) {
                        c.write_all(&pipe).await.unwrap();
                        let mut got = 0usize;
                        let mut buf = Vec::new();
                        let mut chunk = [0u8; 4096];
                        while got < 8 {
                            let n = c.read(&mut chunk).await.unwrap();
                            assert!(n > 0);
                            buf.extend_from_slice(&chunk[..n]);
                            let mut off = 0;
                            while off < buf.len() && got < 8 {
                                if let Ok(ParseStatus::Complete { consumed, .. }) =
                                    parse_frame(&buf[off..])
                                {
                                    off += consumed;
                                    got += 1;
                                    total += 1;
                                } else {
                                    break;
                                }
                            }
                            buf.drain(..off);
                        }
                    }
                    total
                }));
            }

            let mut rw_c = TcpStream::connect(addr).await.unwrap();
            for _ in 0..40 {
                let r = send_and_recv(&mut rw_c, &[b"BGREWRITEAOF"]).await;
                assert!(r.starts_with(b"+Background"), "unexpected reply: {r:?}");
            }

            stop.store(true, Ordering::Release);
            let mut sum = 0i64;
            for w in writers {
                sum += w.await.unwrap();
            }

            let live_raw = send_and_recv(&mut rw_c, &[b"GET", b"k"]).await;
            let live_val = match parse_frame(&live_raw).unwrap() {
                ParseStatus::Complete {
                    frame: RespFrame::BulkString(b),
                    ..
                } => std::str::from_utf8(b).unwrap().parse::<i64>().unwrap(),
                other => panic!("unexpected GET reply: {other:?}"),
            };
            assert_eq!(live_val, sum);

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
            live_val
        });

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let replayed = expanse_kv::router::ServerState::from_config(&replay_cfg).unwrap();
        let val = replayed.engine.get(b"k").unwrap().unwrap();
        let replayed_val: i64 = std::str::from_utf8(&val).unwrap().parse().unwrap();
        assert_eq!(
            replayed_val, expected,
            "round {round}: AOF replay diverged from live state ({replayed_val} != {expected})"
        );
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn tls_large_replies_slow_reader_pipelined_and_quit_do_not_stall() {
    use rustls::RootCertStore;
    use rustls_pki_types::pem::PemObject;
    use rustls_pki_types::{CertificateDer, ServerName};
    use std::process::Command;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio_rustls::TlsConnector;

    let tmp_dir = std::env::temp_dir().join(format!("expanse-kv-tls-flush-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let ca_key = tmp_dir.join("ca.key");
    let ca_cert = tmp_dir.join("ca.pem");
    let cert_path = tmp_dir.join("cert.pem");
    let key_path = tmp_dir.join("key.pem");
    let csr_path = tmp_dir.join("server.csr");
    let ext_path = tmp_dir.join("ext.cnf");
    std::fs::write(
        &ext_path,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();
    assert!(
        Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "ed25519",
                "-nodes",
                "-keyout",
                ca_key.to_str().unwrap(),
                "-out",
                ca_cert.to_str().unwrap(),
                "-days",
                "1",
                "-subj",
                "/CN=expanse-kv-tls-flush-ca",
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("openssl")
            .args([
                "req",
                "-newkey",
                "ed25519",
                "-nodes",
                "-keyout",
                key_path.to_str().unwrap(),
                "-out",
                csr_path.to_str().unwrap(),
                "-subj",
                "/CN=localhost",
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("openssl")
            .args([
                "x509",
                "-req",
                "-in",
                csr_path.to_str().unwrap(),
                "-CA",
                ca_cert.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-out",
                cert_path.to_str().unwrap(),
                "-days",
                "1",
                "-extfile",
                ext_path.to_str().unwrap(),
            ])
            .status()
            .unwrap()
            .success()
    );

    async fn read_exact_frames_throttled<S>(
        stream: &mut S,
        n: usize,
        throttle: bool,
    ) -> Vec<Vec<u8>>
    where
        S: tokio::io::AsyncRead + Unpin,
    {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut frames = Vec::with_capacity(n);
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let mut reads = 0usize;
            while frames.len() < n {
                let r = stream.read(&mut chunk).await.unwrap();
                assert!(
                    r > 0,
                    "unexpected EOF waiting for frame {}/{n}",
                    frames.len()
                );
                buf.extend_from_slice(&chunk[..r]);
                let mut off = 0;
                while off < buf.len() && frames.len() < n {
                    if let Ok(ParseStatus::Complete { consumed, .. }) = parse_frame(&buf[off..]) {
                        frames.push(buf[off..off + consumed].to_vec());
                        off += consumed;
                    } else {
                        break;
                    }
                }
                buf.drain(..off);
                reads += 1;
                if throttle && (reads & 31) == 0 {
                    tokio::task::yield_now().await;
                }
            }
            frames
        })
        .await
        .expect("TLS read timed out (unflushed ciphertext stalled in tokio-rustls)")
    }

    let rt = build_rt();
    rt.block_on(async {
        let cfg = ServerConfig {
            port: 0,
            tls_cert: Some(cert_path),
            tls_key: Some(key_path),
            ..ServerConfig::default()
        };
        let server = RunningServer::bind(&cfg).await.unwrap();
        let addr = server.local_addr();
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move { server.serve(rx).await });

        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(&ca_cert).unwrap() {
            roots.add(cert.unwrap()).unwrap();
        }
        let client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_cfg));

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();

        let val_1m = vec![b'A'; 1_100_000];
        let val_4m = vec![b'B'; 4_000_000];
        tls.write_all(&encode_cmd(&[b"SET", b"big1m", &val_1m]))
            .await
            .unwrap();
        tls.flush().await.unwrap();
        assert_eq!(
            read_exact_frames_throttled(&mut tls, 1, false).await[0],
            b"+OK\r\n"
        );

        tls.write_all(&encode_cmd(&[b"SET", b"big4m", &val_4m]))
            .await
            .unwrap();
        tls.flush().await.unwrap();
        assert_eq!(
            read_exact_frames_throttled(&mut tls, 1, false).await[0],
            b"+OK\r\n"
        );

        // 1. Slow/throttled reader on 1.1 MB and 4 MB GETs: fills the kernel
        //    send buffer so missing `stream.flush()` in `handle_resp_conn`
        //    deterministically traps tail ciphertext in `tokio-rustls`.
        for round in 0..4usize {
            tls.write_all(&encode_cmd(&[b"GET", b"big1m"]))
                .await
                .unwrap();
            tls.flush().await.unwrap();
            let got1 = read_exact_frames_throttled(&mut tls, 1, true).await;
            assert!(
                got1[0].len() > 1_100_000,
                "round {round}: 1.1 MB reply truncated"
            );

            tls.write_all(&encode_cmd(&[b"GET", b"big4m"]))
                .await
                .unwrap();
            tls.flush().await.unwrap();
            let got4 = read_exact_frames_throttled(&mut tls, 1, true).await;
            assert!(
                got4[0].len() > 4_000_000,
                "round {round}: 4 MB reply truncated"
            );
        }

        // 2. Pipelined large replies (two 1.1 MB GETs in one write).
        let mut pipe = Vec::new();
        pipe.extend_from_slice(&encode_cmd(&[b"GET", b"big1m"]));
        pipe.extend_from_slice(&encode_cmd(&[b"GET", b"big1m"]));
        tls.write_all(&pipe).await.unwrap();
        tls.flush().await.unwrap();
        let piped = read_exact_frames_throttled(&mut tls, 2, true).await;
        assert!(piped[0].len() > 1_100_000 && piped[1].len() > 1_100_000);

        // 3. Large reply followed immediately by QUIT in one pipeline:
        //    both full 1.1 MB reply and +OK for QUIT must arrive before clean EOF.
        let mut quit_pipe = Vec::new();
        quit_pipe.extend_from_slice(&encode_cmd(&[b"GET", b"big1m"]));
        quit_pipe.extend_from_slice(&encode_cmd(&[b"QUIT"]));
        tls.write_all(&quit_pipe).await.unwrap();
        tls.flush().await.unwrap();
        let quit_replies = read_exact_frames_throttled(&mut tls, 2, true).await;
        assert!(quit_replies[0].len() > 1_100_000);
        assert_eq!(quit_replies[1], b"+OK\r\n");

        // Clean TLS close_notify EOF must arrive within timeout.
        let mut eof_buf = [0u8; 64];
        let eof_n = tokio::time::timeout(Duration::from_secs(5), tls.read(&mut eof_buf))
            .await
            .expect("timed out waiting for TLS close_notify EOF")
            .unwrap();
        assert_eq!(eof_n, 0, "expected clean TLS EOF after QUIT");

        tx.send(true).unwrap();
        handle.await.unwrap().unwrap();
    });

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn tcp_aof_eviction_and_type_reuse_replays_cleanly_across_policies() {
    use expanse_kv_engine::{EngineConfig, EvictionPolicy};

    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-tcp-evict-aof-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let rt = build_rt();
    for policy in [FsyncPolicy::Always, FsyncPolicy::EverySec, FsyncPolicy::No] {
        let aof_path = tmp_dir.join(format!("evict-{policy:?}.aof"));
        let expected_keys: Vec<(Vec<u8>, Vec<u8>)> = rt.block_on(async {
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: policy,
                engine: EngineConfig {
                    max_memory: 24 * 1024,
                    eviction_policy: EvictionPolicy::AllKeysLru,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            let val = vec![b'v'; 1024];
            let mut inserted = Vec::new();
            for i in 0..50u32 {
                let k = format!("ev:{i:02}").into_bytes();
                assert_eq!(
                    send_and_recv(&mut client, &[b"SET", &k, &val]).await,
                    b"+OK\r\n"
                );
                inserted.push(k);
            }

            // Find an evicted key and reuse it as a Hash over TCP.
            let mut reused_key = None;
            for k in &inserted {
                let r = send_and_recv(&mut client, &[b"GET", k]).await;
                if r == b"$-1\r\n" {
                    assert_eq!(
                        send_and_recv(&mut client, &[b"HSET", k, b"f", b"hashval"]).await,
                        b":1\r\n"
                    );
                    reused_key = Some(k.clone());
                    break;
                }
            }
            let reused = reused_key.expect("expected at least one evicted key over TCP");

            // Record every key's TYPE over TCP before shutdown.
            let mut live_types = Vec::new();
            for k in &inserted {
                let ty = send_and_recv(&mut client, &[b"TYPE", k]).await;
                live_types.push((k.clone(), ty));
            }
            assert!(
                live_types
                    .iter()
                    .any(|(k, ty)| k == &reused && ty == b"+hash\r\n"),
                "reused evicted key must have type hash"
            );

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
            live_types
        });

        // Restart server with unlimited memory and verify every key's TYPE matches.
        rt.block_on(async {
            let replay_cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&replay_cfg).await.unwrap();
            let addr = server.local_addr();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut client = TcpStream::connect(addr).await.unwrap();
            for (k, expected_ty) in &expected_keys {
                let got_ty = send_and_recv(&mut client, &[b"TYPE", k]).await;
                assert_eq!(
                    &got_ty,
                    expected_ty,
                    "policy={policy:?} key={} type diverged after restart",
                    String::from_utf8_lossy(k)
                );
            }

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        });
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn tcp_aof_eviction_sigkill_recovery_across_fsync_policies() {
    use expanse_kv_engine::{EngineConfig, EvictionPolicy};
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-sigkill-optd-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let rt = build_rt();

    for fsync_str in ["always", "everysec", "no"] {
        let aof_path = tmp_dir.join(format!("sigkill_{fsync_str}.aof"));
        // Reserve an ephemeral port and release it just before spawning the server.
        let port = {
            let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap().port()
        };

        let mut child = Command::new(bin)
            .args([
                "serve",
                "--bind",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--maxmemory",
                "16384",
                "--eviction",
                "allkeys-lru",
                "--aof",
                aof_path.to_str().unwrap(),
                "--fsync",
                fsync_str,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("failed to spawn expanse-kv binary");

        let addr = format!("127.0.0.1:{port}");
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut client = rt.block_on(async {
            loop {
                match TcpStream::connect(&addr).await {
                    Ok(s) => break s,
                    Err(_) if Instant::now() < deadline => {
                        tokio::task::yield_now().await;
                    }
                    Err(e) => panic!("server ({fsync_str}) did not start in time: {e}"),
                }
            }
        });

        let val = vec![b'k'; 512];
        let count: u32 = if fsync_str == "always" { 45 } else { 80 };
        let last_key = format!("sk:{fsync_str}:{:03}", count - 1).into_bytes();

        rt.block_on(async {
            for i in 0..count {
                let k = format!("sk:{fsync_str}:{i:03}").into_bytes();
                let r = send_and_recv(&mut client, &[b"SET", &k, &val]).await;
                assert_eq!(r, b"+OK\r\n", "policy={fsync_str} SET {i} failed: {r:?}");
            }
        });
        drop(client);

        // Hard-kill the server process (`SIGKILL` on Unix).
        child.kill().expect("SIGKILL failed");
        let _ = child.wait();

        // Recover by restarting with the same AOF file (unlimited memory for
        // replay verification).
        let replay_cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let replayed = expanse_kv::router::ServerState::from_config(&replay_cfg)
            .unwrap_or_else(|e| panic!("SIGKILL replay failed under {fsync_str}: {e}"));

        if fsync_str == "always" {
            // Under Always, the last acknowledged SET MUST survive SIGKILL.
            assert_eq!(
                replayed.engine.get(&last_key).unwrap().as_deref(),
                Some(val.as_slice()),
                "last acknowledged SET lost after SIGKILL under fsync=always"
            );
            // Evictions must also have been logged, keeping recovered key count
            // strictly below the total inserted count.
            let mut present = 0u32;
            for i in 0..count {
                let k = format!("sk:{fsync_str}:{i:03}").into_bytes();
                if replayed.engine.get(&k).unwrap().is_some() {
                    present += 1;
                }
            }
            assert!(
                present > 0 && present < count,
                "expected evicted subset after SIGKILL under always, got {present}/{count}"
            );
        }
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

/// Real-process `SIGKILL` test for the 1 s `write(2)`-only AOF tick under
/// `--fsync no`: an idle server with a small acknowledged write (well below
/// the 256 KiB `BufWriter` threshold) flushes buffered bytes to the OS page
/// cache on the background tick so the write survives `SIGKILL` and replays
/// cleanly. Fails without the `FsyncPolicy::No` tick branch.
#[test]
fn tcp_aof_no_idle_tick_survives_sigkill() {
    use expanse_kv_engine::{EngineConfig, EvictionPolicy};
    use std::time::Duration;

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-no-tick-sigkill-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let aof_path = tmp_dir.join("appendonly.aof");
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let mut child = std::process::Command::new(bin)
        .args([
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--aof",
            aof_path.to_str().unwrap(),
            "--fsync",
            "no",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn expanse-kv subprocess");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut client = rt.block_on(async {
        for _ in 0..100 {
            if let Ok(s) = TcpStream::connect(("127.0.0.1", port)).await {
                return s;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("expanse-kv subprocess failed to listen on port {port}");
    });

    rt.block_on(async {
        let r = send_and_recv(&mut client, &[b"SET", b"idle_no_key", b"idle_no_val"]).await;
        assert_eq!(r, b"+OK\r\n");
    });
    drop(client);

    // Bounded poll until the 1 s background write(2)-only tick flushes the
    // small write out of the 256 KiB BufWriter into the OS page cache.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut flushed_len = 0u64;
    while std::time::Instant::now() < deadline {
        flushed_len = std::fs::metadata(&aof_path).map(|m| m.len()).unwrap_or(0);
        if flushed_len > 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        flushed_len > 0,
        "idle --fsync no server did not flush buffered write within 5 s"
    );

    // Hard-kill the server process (SIGKILL on Unix).
    child.kill().expect("SIGKILL failed");
    let _ = child.wait();

    // Replay the AOF and confirm the write survived SIGKILL.
    let replay_cfg = ServerConfig {
        port: 0,
        aof_path: Some(aof_path),
        fsync_policy: FsyncPolicy::No,
        engine: EngineConfig {
            max_memory: 0,
            eviction_policy: EvictionPolicy::NoEviction,
            shards: 4,
        },
        ..ServerConfig::default()
    };
    let replayed = expanse_kv::router::ServerState::from_config(&replay_cfg)
        .expect("replay after SIGKILL under fsync=no failed");
    assert_eq!(
        replayed.engine.get(b"idle_no_key").unwrap().as_deref(),
        Some(b"idle_no_val".as_slice()),
        "acknowledged write flushed by 1 s tick under fsync=no must survive SIGKILL"
    );

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn sigkill_zero_acked_write_loss_under_everysec_and_no() {
    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-sigkill-flush-{}", std::process::id()));
    if tmp_dir.exists() {
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let rt = build_rt();

    for (policy_flag, policy_enum) in [("everysec", FsyncPolicy::EverySec), ("no", FsyncPolicy::No)]
    {
        let aof_path = tmp_dir.join(format!("appendonly-{policy_flag}.aof"));
        let port = {
            let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap().port()
        };

        let mut child = std::process::Command::new(bin)
            .args([
                "serve",
                "--bind",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--aof",
                aof_path.to_str().unwrap(),
                "--fsync",
                policy_flag,
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("failed to spawn expanse-kv binary");

        let connect_result = rt.block_on(async {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut client = loop {
                match TcpStream::connect(("127.0.0.1", port)).await {
                    Ok(s) => break s,
                    Err(_) if std::time::Instant::now() < deadline => {
                        tokio::task::yield_now().await;
                    }
                    Err(e) => return Err(format!("connect timed out for {policy_flag}: {e}")),
                }
            };

            for i in 0..128usize {
                let k = format!("sigkill:{i}");
                let v = format!("val:{i}");
                let reply = send_and_recv(&mut client, &[b"SET", k.as_bytes(), v.as_bytes()]).await;
                assert_eq!(reply, b"+OK\r\n", "policy {policy_flag}: SET {i} failed");
            }
            Ok(())
        });

        // Hard-kill the server process immediately (SIGKILL on Unix) so any
        // un-flushed user-space BufWriter bytes would be lost.
        child.kill().expect("failed to kill child process");
        let _exit = child.wait().expect("failed to reap child process");
        connect_result.unwrap();

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: policy_enum,
            ..ServerConfig::default()
        };
        let replayed = expanse_kv::router::ServerState::from_config(&replay_cfg).unwrap();
        let mut missing = 0usize;
        for i in 0..128usize {
            let k = format!("sigkill:{i}");
            let expected = format!("val:{i}").into_bytes();
            if replayed.engine.get(k.as_bytes()).unwrap() != Some(expected) {
                missing += 1;
            }
        }
        assert_eq!(
            missing, 0,
            "policy `{policy_flag}` lost {missing}/128 acknowledged writes across SIGKILL"
        );
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

async fn read_n_frames_generic<S>(stream: &mut S, n: usize) -> Vec<Vec<u8>>
where
    S: tokio::io::AsyncRead + Unpin,
{
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut frames = Vec::with_capacity(n);
        let mut buf = Vec::new();
        let mut chunk = [0u8; 8192];
        while frames.len() < n {
            let r = stream.read(&mut chunk).await.unwrap();
            assert!(
                r > 0,
                "unexpected EOF waiting for frame {}/{n}",
                frames.len()
            );
            buf.extend_from_slice(&chunk[..r]);
            let mut off = 0;
            while off < buf.len() && frames.len() < n {
                if let Ok(ParseStatus::Complete { consumed, .. }) = parse_frame(&buf[off..]) {
                    frames.push(buf[off..off + consumed].to_vec());
                    off += consumed;
                } else {
                    break;
                }
            }
            buf.drain(..off);
        }
        frames
    })
    .await
    .expect("timed out waiting for RESP frames (possible socket/TLS stall)")
}

#[test]
fn tcp_and_tls_batch_flush_all_exit_paths_and_mid_batch_1mib_threshold() {
    use rustls::RootCertStore;
    use rustls_pki_types::pem::PemObject;
    use rustls_pki_types::{CertificateDer, ServerName};
    use std::process::Command;
    use std::sync::Arc;
    use tokio_rustls::TlsConnector;

    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-batch-paths-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // Generate ephemeral test CA + leaf cert for TLS exit-path verification.
    let ca_key = tmp_dir.join("ca.key");
    let ca_cert = tmp_dir.join("ca.pem");
    let cert_path = tmp_dir.join("cert.pem");
    let key_path = tmp_dir.join("key.pem");
    let csr_path = tmp_dir.join("server.csr");
    let ext_path = tmp_dir.join("ext.cnf");
    std::fs::write(
        &ext_path,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();
    assert!(
        Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "ed25519",
                "-nodes",
                "-keyout",
                ca_key.to_str().unwrap(),
                "-out",
                ca_cert.to_str().unwrap(),
                "-days",
                "1",
                "-subj",
                "/CN=expanse-kv-batch-ca",
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("openssl")
            .args([
                "req",
                "-newkey",
                "ed25519",
                "-nodes",
                "-keyout",
                key_path.to_str().unwrap(),
                "-out",
                csr_path.to_str().unwrap(),
                "-subj",
                "/CN=localhost",
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("openssl")
            .args([
                "x509",
                "-req",
                "-in",
                csr_path.to_str().unwrap(),
                "-CA",
                ca_cert.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-out",
                cert_path.to_str().unwrap(),
                "-days",
                "1",
                "-extfile",
                ext_path.to_str().unwrap(),
            ])
            .status()
            .unwrap()
            .success()
    );

    let rt = build_rt();
    for use_tls in [false, true] {
        let aof_path = tmp_dir.join(format!("paths-tls-{use_tls}.aof"));
        rt.block_on(async {
            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::EverySec,
                tls_cert: use_tls.then(|| cert_path.clone()),
                tls_key: use_tls.then(|| key_path.clone()),
                ..ServerConfig::default()
            };
            let server = RunningServer::bind(&cfg).await.unwrap();
            let addr = server.local_addr();
            let state = server.state();
            let (tx, rx) = watch::channel(false);
            let handle = tokio::spawn(async move { server.serve(rx).await });

            let mut roots = RootCertStore::empty();
            for cert in CertificateDer::pem_file_iter(&ca_cert).unwrap() {
                roots.add(cert.unwrap()).unwrap();
            }
            let client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
            let connector = TlsConnector::from(Arc::new(client_cfg));

            // Helper macro to run the full exit-path matrix on either TCP or TLS.
            macro_rules! run_matrix {
                ($connect:expr) => {{
                    // 1. Normal P=16 pipeline batch: must flush to disk before reply
                    //    with at most 1 flush for the whole 16-SET batch.
                    let mut c = $connect;
                    let flushes_before = state.aof_flushes_total();
                    let mut pipe = Vec::new();
                    for i in 0..16u32 {
                        let k = format!("p16:{i:02}");
                        pipe.extend_from_slice(&encode_cmd(&[b"SET", k.as_bytes(), b"val"]));
                    }
                    c.write_all(&pipe).await.unwrap();
                    c.flush().await.unwrap();
                    let replies = read_n_frames_generic(&mut c, 16).await;
                    assert!(replies.iter().all(|r| r == b"+OK\r\n"));
                    assert!(
                        state.aof_flushes_total() - flushes_before >= 1,
                        "P=16 batch must flush AOF before replying"
                    );
                    let len1 = std::fs::metadata(&aof_path).unwrap().len();
                    assert!(len1 > 0);

                    // 2. 1 MiB mid-batch REPLY_FLUSH_THRESHOLD_BYTES flush:
                    //    SET big (1.1 MiB) -> pipeline [SET pre, GET big, SET post].
                    let big_val = vec![b'B'; 1_100_000];
                    c.write_all(&encode_cmd(&[b"SET", b"big", &big_val]))
                        .await
                        .unwrap();
                    c.flush().await.unwrap();
                    assert_eq!(read_n_frames_generic(&mut c, 1).await[0], b"+OK\r\n");
                    let len_before_1m = std::fs::metadata(&aof_path).unwrap().len();

                    let mut pipe_1m = Vec::new();
                    pipe_1m.extend_from_slice(&encode_cmd(&[b"SET", b"mid:pre", b"1"]));
                    pipe_1m.extend_from_slice(&encode_cmd(&[b"GET", b"big"]));
                    pipe_1m.extend_from_slice(&encode_cmd(&[b"SET", b"mid:post", b"2"]));
                    c.write_all(&pipe_1m).await.unwrap();
                    c.flush().await.unwrap();
                    let r_1m = read_n_frames_generic(&mut c, 3).await;
                    assert_eq!(r_1m[0], b"+OK\r\n");
                    assert_eq!(r_1m[2], b"+OK\r\n");
                    let len_after_1m = std::fs::metadata(&aof_path).unwrap().len();
                    assert!(len_after_1m > len_before_1m);

                    // 3. MULTI / EXEC batch: flushed immediately before reply.
                    let len_before_tx = std::fs::metadata(&aof_path).unwrap().len();
                    let mut pipe_tx = Vec::new();
                    pipe_tx.extend_from_slice(&encode_cmd(&[b"MULTI"]));
                    pipe_tx.extend_from_slice(&encode_cmd(&[b"SET", b"tx:k", b"tx:v"]));
                    pipe_tx.extend_from_slice(&encode_cmd(&[b"EXEC"]));
                    c.write_all(&pipe_tx).await.unwrap();
                    c.flush().await.unwrap();
                    let r_tx = read_n_frames_generic(&mut c, 3).await;
                    assert_eq!(r_tx[0], b"+OK\r\n");
                    assert_eq!(r_tx[1], b"+QUEUED\r\n");
                    assert_eq!(r_tx[2], b"*1\r\n+OK\r\n");
                    assert!(std::fs::metadata(&aof_path).unwrap().len() > len_before_tx);

                    // 4. SET + command error (WRONGTYPE) in one pipeline.
                    let len_before_cerr = std::fs::metadata(&aof_path).unwrap().len();
                    let mut pipe_ce = Vec::new();
                    pipe_ce.extend_from_slice(&encode_cmd(&[b"SET", b"cerr:k", b"str"]));
                    pipe_ce.extend_from_slice(&encode_cmd(&[b"HSET", b"cerr:k", b"f", b"v"]));
                    c.write_all(&pipe_ce).await.unwrap();
                    c.flush().await.unwrap();
                    let r_ce = read_n_frames_generic(&mut c, 2).await;
                    assert_eq!(r_ce[0], b"+OK\r\n");
                    assert!(r_ce[1].starts_with(b"-WRONGTYPE"));
                    assert!(std::fs::metadata(&aof_path).unwrap().len() > len_before_cerr);

                    // 5. SET + QUIT in one pipeline: flushed before close.
                    let len_before_quit = std::fs::metadata(&aof_path).unwrap().len();
                    let mut pipe_q = Vec::new();
                    pipe_q.extend_from_slice(&encode_cmd(&[b"SET", b"quit:k", b"bye"]));
                    pipe_q.extend_from_slice(&encode_cmd(&[b"QUIT"]));
                    c.write_all(&pipe_q).await.unwrap();
                    c.flush().await.unwrap();
                    let r_q = read_n_frames_generic(&mut c, 2).await;
                    assert_eq!(r_q[0], b"+OK\r\n");
                    assert_eq!(r_q[1], b"+OK\r\n");
                    assert!(std::fs::metadata(&aof_path).unwrap().len() > len_before_quit);

                    // 6. SET + protocol error in one pipeline on a fresh connection.
                    let mut c2 = $connect;
                    let len_before_perr = std::fs::metadata(&aof_path).unwrap().len();
                    let mut pipe_pe = Vec::new();
                    pipe_pe.extend_from_slice(&encode_cmd(&[b"SET", b"perr:k", b"ok"]));
                    pipe_pe.extend_from_slice(b"*notanumber\r\n");
                    c2.write_all(&pipe_pe).await.unwrap();
                    c2.flush().await.unwrap();
                    let r_pe = read_n_frames_generic(&mut c2, 2).await;
                    assert_eq!(r_pe[0], b"+OK\r\n");
                    assert!(r_pe[1].starts_with(b"-ERR Protocol error"));
                    assert!(std::fs::metadata(&aof_path).unwrap().len() > len_before_perr);
                }};
            }

            if use_tls {
                run_matrix!({
                    let tcp = TcpStream::connect(addr).await.unwrap();
                    connector
                        .connect(ServerName::try_from("localhost").unwrap(), tcp)
                        .await
                        .unwrap()
                });
            } else {
                run_matrix!(TcpStream::connect(addr).await.unwrap());
            }

            // Confirm every key from every exit path is ALREADY in the on-disk AOF
            // before graceful shutdown!
            let raw_aof = std::fs::read(&aof_path).unwrap();
            for needle in [
                b"p16:15".as_slice(),
                b"mid:pre".as_slice(),
                b"mid:post".as_slice(),
                b"tx:k".as_slice(),
                b"cerr:k".as_slice(),
                b"quit:k".as_slice(),
                b"perr:k".as_slice(),
            ] {
                assert!(
                    raw_aof.windows(needle.len()).any(|w| w == needle),
                    "use_tls={use_tls}: expected {:?} flushed to AOF before shutdown",
                    String::from_utf8_lossy(needle)
                );
            }

            tx.send(true).unwrap();
            handle.await.unwrap().unwrap();
        });
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn sigkill_pipelined_batch_flush_zero_acked_write_loss_everysec_and_no() {
    let tmp_dir =
        std::env::temp_dir().join(format!("expanse-kv-sigkill-p16-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let rt = build_rt();

    for (policy_flag, policy_enum) in [("everysec", FsyncPolicy::EverySec), ("no", FsyncPolicy::No)]
    {
        let aof_path = tmp_dir.join(format!("p16-{policy_flag}.aof"));
        let port = {
            let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap().port()
        };

        let mut child = std::process::Command::new(bin)
            .args([
                "serve",
                "--bind",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--aof",
                aof_path.to_str().unwrap(),
                "--fsync",
                policy_flag,
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("failed to spawn expanse-kv binary");

        let connect_result = rt.block_on(async {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut client = loop {
                match TcpStream::connect(("127.0.0.1", port)).await {
                    Ok(s) => break s,
                    Err(_) if std::time::Instant::now() < deadline => {
                        tokio::task::yield_now().await;
                    }
                    Err(e) => return Err(format!("connect timed out for {policy_flag}: {e}")),
                }
            };

            // Send 16 pipelined batches of P=16 SETs (256 acknowledged writes total).
            for batch in 0..16usize {
                let mut pipe = Vec::new();
                for j in 0..16usize {
                    let idx = batch * 16 + j;
                    let k = format!("p16kill:{idx:03}");
                    let v = format!("val:{idx:03}");
                    pipe.extend_from_slice(&encode_cmd(&[b"SET", k.as_bytes(), v.as_bytes()]));
                }
                client.write_all(&pipe).await.unwrap();
                let replies = read_n_frames_generic(&mut client, 16).await;
                assert!(
                    replies.iter().all(|r| r == b"+OK\r\n"),
                    "policy {policy_flag}: batch {batch} had non-OK reply"
                );
            }
            Ok(())
        });

        child.kill().expect("failed to kill child process");
        let _exit = child.wait().expect("failed to reap child process");
        connect_result.unwrap();

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: policy_enum,
            ..ServerConfig::default()
        };
        let replayed = expanse_kv::router::ServerState::from_config(&replay_cfg).unwrap();
        let mut missing = 0usize;
        for idx in 0..256usize {
            let k = format!("p16kill:{idx:03}");
            let expected = format!("val:{idx:03}").into_bytes();
            if replayed.engine.get(k.as_bytes()).unwrap() != Some(expected) {
                missing += 1;
            }
        }
        assert_eq!(
            missing, 0,
            "policy `{policy_flag}` lost {missing}/256 pipelined P=16 acknowledged writes across SIGKILL"
        );
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn tcp_combo_pipelined_evicting_sets_sigkill_zero_acked_loss() {
    use expanse_kv_engine::{EngineConfig, EvictionPolicy};

    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-combo-sigkill-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let rt = build_rt();

    for policy_flag in ["everysec", "no"] {
        let aof_path = tmp_dir.join(format!("combo_sigkill_{policy_flag}.aof"));
        let port = {
            let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap().port()
        };

        let mut child = std::process::Command::new(bin)
            .args([
                "serve",
                "--bind",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--maxmemory",
                "16384",
                "--eviction",
                "allkeys-lru",
                "--aof",
                aof_path.to_str().unwrap(),
                "--fsync",
                policy_flag,
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("failed to spawn expanse-kv binary");

        let val = vec![b'p'; 512];
        let connect_result = rt.block_on(async {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut client = loop {
                match TcpStream::connect(("127.0.0.1", port)).await {
                    Ok(s) => break s,
                    Err(_) if std::time::Instant::now() < deadline => {
                        tokio::task::yield_now().await;
                    }
                    Err(e) => return Err(format!("connect timed out for {policy_flag}: {e}")),
                }
            };

            // Send 5 pipelined batches of P=16 evicting SETs (80 acknowledged SETs).
            for batch in 0..5usize {
                let mut pipe = Vec::new();
                for j in 0..16usize {
                    let idx = batch * 16 + j;
                    let k = format!("cev:{idx:03}");
                    pipe.extend_from_slice(&encode_cmd(&[b"SET", k.as_bytes(), &val]));
                }
                client.write_all(&pipe).await.unwrap();
                let mut reply_buf = Vec::new();
                let mut tmp = [0u8; 4096];
                while reply_buf.len() < 16 * 5 {
                    let n = client.read(&mut tmp).await.unwrap();
                    assert!(n > 0, "server closed connection unexpectedly");
                    reply_buf.extend_from_slice(&tmp[..n]);
                }
                assert_eq!(reply_buf, b"+OK\r\n".repeat(16));
            }
            Ok(())
        });

        // Hard-kill immediately after receiving the final pipelined batch's replies.
        child.kill().expect("SIGKILL failed");
        let _ = child.wait();
        connect_result.unwrap();

        let replay_cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let replayed = expanse_kv::router::ServerState::from_config(&replay_cfg)
            .unwrap_or_else(|e| panic!("combo SIGKILL replay failed ({policy_flag}): {e}"));

        // Final key (cev:079) from the last acknowledged batch MUST survive SIGKILL,
        // and eviction DELs must also have been flushed (present < 80).
        assert_eq!(
            replayed.engine.get(b"cev:079").unwrap().as_deref(),
            Some(val.as_slice()),
            "policy `{policy_flag}` lost final acknowledged pipelined evicting SET across SIGKILL"
        );
        let mut present = 0usize;
        for idx in 0..80usize {
            let k = format!("cev:{idx:03}");
            if replayed.engine.get(k.as_bytes()).unwrap().is_some() {
                present += 1;
            }
        }
        assert!(
            present > 0 && present < 80,
            "policy `{policy_flag}` expected evicted subset after pipelined SIGKILL, got {present}/80"
        );
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}
