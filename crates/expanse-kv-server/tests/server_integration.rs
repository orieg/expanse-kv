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

/// Parses the bound port from a complete `expanse-kv listening on <addr>` line
/// in the subprocess stderr file. Ignores incomplete trailing lines and ignores
/// the separate `expanse-kv metrics listening on ...` line.
fn parse_listening_port_from_stderr(bytes: &[u8]) -> Option<u16> {
    const PREFIX: &str = "expanse-kv listening on ";
    let text = String::from_utf8_lossy(bytes);
    let (complete, _) = text.rsplit_once('\n')?;
    for line in complete.lines() {
        if let Some(addr_str) = line.strip_prefix(PREFIX)
            && let Ok(addr) = addr_str.trim().parse::<std::net::SocketAddr>()
            && addr.port() != 0
        {
            return Some(addr.port());
        }
    }
    None
}

/// Shared helper for subprocess-spawning `SIGKILL` integration tests.
///
/// Redirects child stderr to a temp file, kills and reaps the child on `Drop`
/// (including panic unwind), and formats full diagnostics (`policy`, `SET`
/// index, `try_wait()` exit status, `port`, and stderr tail) on connect
/// failure, EOF, or unexpected reply. Does not add retries of test bodies.
struct SubprocessGuard {
    child: std::process::Child,
    stderr_path: std::path::PathBuf,
    port: u16,
    policy: String,
}

impl SubprocessGuard {
    fn spawn(
        bin: &str,
        args: &[&str],
        stderr_path: std::path::PathBuf,
        port: u16,
        policy: &str,
    ) -> Self {
        let stderr_file = std::fs::File::create(&stderr_path)
            .expect("failed to create subprocess stderr temp file");
        let child = std::process::Command::new(bin)
            .args(args)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::from(stderr_file))
            .spawn()
            .expect("failed to spawn expanse-kv subprocess");
        Self {
            child,
            stderr_path,
            port,
            policy: policy.to_string(),
        }
    }

    /// Spawns `expanse-kv serve --bind 127.0.0.1 --port 0 <extra_args...>` and
    /// waits until the child prints `expanse-kv listening on 127.0.0.1:<port>`
    /// to its stderr file, eliminating the probe-bind-then-drop port race and
    /// binding readiness strictly to this child process.
    fn spawn_ephemeral(
        bin: &str,
        extra_args: &[&str],
        stderr_path: std::path::PathBuf,
        policy: &str,
    ) -> Self {
        let mut args = Vec::with_capacity(5 + extra_args.len());
        args.extend_from_slice(&["serve", "--bind", "127.0.0.1", "--port", "0"]);
        args.extend_from_slice(extra_args);
        let mut guard = Self::spawn(bin, &args, stderr_path, 0, policy);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if let Ok(bytes) = std::fs::read(&guard.stderr_path)
                && let Some(port) = parse_listening_port_from_stderr(&bytes)
            {
                guard.port = port;
                return guard;
            }
            match guard.child.try_wait() {
                Ok(Some(_)) => {
                    panic!(
                        "{}",
                        guard.format_diagnostics(
                            None,
                            "expanse-kv subprocess exited before reporting listening address"
                        )
                    );
                }
                Ok(None) => {}
                Err(e) => {
                    panic!(
                        "{}",
                        guard.format_diagnostics(
                            None,
                            &format!("try_wait failed while waiting for listening address: {e}")
                        )
                    );
                }
            }
            if std::time::Instant::now() >= deadline {
                panic!(
                    "{}",
                    guard.format_diagnostics(
                        None,
                        "expanse-kv subprocess did not report listening address within 10s"
                    )
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    fn port(&self) -> u16 {
        self.port
    }

    fn kill_and_wait(&mut self) {
        self.child.kill().expect("SIGKILL failed");
        let _ = self.child.wait();
    }

    fn stderr_tail(&self, max_bytes: usize) -> String {
        match std::fs::read(&self.stderr_path) {
            Ok(bytes) if bytes.is_empty() => "<empty>".to_string(),
            Ok(bytes) => {
                let start = bytes.len().saturating_sub(max_bytes);
                String::from_utf8_lossy(&bytes[start..]).into_owned()
            }
            Err(e) => format!("<unreadable stderr file: {e}>"),
        }
    }

    fn format_diagnostics(&mut self, set_index: Option<u32>, detail: &str) -> String {
        self.format_diagnostics_with_grace(set_index, detail, std::time::Duration::from_secs(1))
    }

    fn format_diagnostics_with_grace(
        &mut self,
        set_index: Option<u32>,
        detail: &str,
        grace: std::time::Duration,
    ) -> String {
        // Failure-path-only bounded grace poll: a crashing server can close its
        // TCP socket microseconds before the kernel reaps the process, so a
        // single immediate try_wait() can falsely report "still running".
        let deadline = std::time::Instant::now() + grace;
        let status_desc = loop {
            match self.child.try_wait() {
                Ok(Some(status)) => break format!("exited ({status})"),
                Ok(None) => {
                    if std::time::Instant::now() >= deadline {
                        break format!("still running after {}ms", grace.as_millis());
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(e) => break format!("try_wait error ({e})"),
            }
        };
        // Read stderr after the poll so late-flushed crash lines are captured.
        let tail = self.stderr_tail(4096);
        format!(
            "{detail} [policy={}, set_index={set_index:?}, port={}, child_status={status_desc}, stderr_tail={tail:?}]",
            self.policy, self.port
        )
    }

    async fn send_and_recv(
        &mut self,
        stream: &mut TcpStream,
        cmd: &[&[u8]],
        set_index: Option<u32>,
    ) -> Vec<u8> {
        let wire = encode_cmd(cmd);
        if let Err(e) = stream.write_all(&wire).await {
            panic!(
                "{}",
                self.format_diagnostics(set_index, &format!("write error: {e}"))
            );
        }
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = match stream.read(&mut chunk).await {
                Ok(n) => n,
                Err(e) => {
                    panic!(
                        "{}",
                        self.format_diagnostics(set_index, &format!("read error: {e}"))
                    );
                }
            };
            if n == 0 {
                panic!(
                    "{}",
                    self.format_diagnostics(set_index, "unexpected EOF while reading RESP frame")
                );
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Ok(ParseStatus::Complete { consumed, .. }) = parse_frame(&buf) {
                return buf[..consumed].to_vec();
            }
        }
    }
}

impl Drop for SubprocessGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn subprocess_guard_reports_early_exit_status_and_stderr_line() {
    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-guard-diag-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let stderr_path = tmp_dir.join("early_exit.stderr");
    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let bad_flag = "--invalid-flag-for-subprocess-guard-test";

    let mut guard = SubprocessGuard::spawn(bin, &[bad_flag], stderr_path, 12345, "everysec");

    // Synchronize directly on the child exiting on the invalid flag (no sleep).
    let status = guard.child.wait().expect("wait for early child exit");
    assert!(
        !status.success(),
        "expected non-zero exit status on invalid flag"
    );

    let msg = guard.format_diagnostics(Some(7), "unexpected EOF while reading RESP frame");
    assert!(
        msg.contains("policy=everysec"),
        "diagnostic missing policy: {msg}"
    );
    assert!(
        msg.contains("set_index=Some(7)"),
        "diagnostic missing set_index: {msg}"
    );
    assert!(msg.contains("port=12345"), "diagnostic missing port: {msg}");
    assert!(
        msg.contains("child_status=exited ("),
        "diagnostic missing child exit status: {msg}"
    );
    assert!(
        msg.contains(bad_flag),
        "diagnostic missing child stderr line containing {bad_flag:?}: {msg}"
    );

    drop(guard);
    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[cfg(unix)]
#[test]
fn subprocess_guard_waits_for_delayed_child_exit_in_diagnostics() {
    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-guard-delayed-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let stderr_path = tmp_dir.join("delayed_exit.stderr");

    let mut guard = SubprocessGuard::spawn(
        "sh",
        &["-c", "sleep 0.15; echo delayed-crash-marker >&2; exit 77"],
        stderr_path,
        12346,
        "always",
    );

    // Call format_diagnostics immediately without waiting on the child first:
    // with the 1 s failure-path grace poll, the delayed exit and stderr line
    // must both be captured (without the grace poll, try_wait() races and
    // reports "still running").
    let msg = guard.format_diagnostics(Some(3), "unexpected EOF while reading RESP frame");
    assert!(
        msg.contains("child_status=exited ("),
        "expected exited status after grace poll, got: {msg}"
    );
    assert!(
        msg.contains("77"),
        "expected exit code 77 in diagnostics, got: {msg}"
    );
    assert!(
        msg.contains("delayed-crash-marker"),
        "expected delayed stderr line in diagnostics, got: {msg}"
    );

    drop(guard);
    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

/// Discriminating test for the `#121` probe-bind-then-drop port race fix:
///
/// 1. Parser contract: `parse_listening_port_from_stderr` ignores the
///    `expanse-kv metrics listening on ...` line and incomplete trailing lines,
///    and parses the exact `expanse-kv listening on <addr>` line.
/// 2. Probe-drop failure mode (old pattern): when a sibling listener occupies
///    the probed port (accepts and closes), a child spawned with `--port <p>`
///    exits non-zero while `TcpStream::connect` succeeds against the wrong
///    listener and hits unexpected EOF (`n == 0`) on `PING`.
/// 3. `spawn_ephemeral` (`--port 0`): while that sibling listener still holds
///    its port, `spawn_ephemeral` returns the child's own OS-assigned port
///    (`!= occupied_port`), `PING` returns `+PONG\r\n`, and after
///    `kill_and_wait()` connecting to that port is refused.
#[test]
fn subprocess_guard_spawn_ephemeral_avoids_probe_drop_port_hijack() {
    assert_eq!(
        parse_listening_port_from_stderr(
            b"expanse-kv metrics listening on http://127.0.0.1:9121/metrics\n"
        ),
        None,
        "must ignore metrics listening line"
    );
    assert_eq!(
        parse_listening_port_from_stderr(b"expanse-kv listening on 127.0.0.1:4567"),
        None,
        "must ignore incomplete trailing line without newline"
    );
    assert_eq!(
        parse_listening_port_from_stderr(
            b"expanse-kv listening on 127.0.0.1:45678\nexpanse-kv metrics listening on http://127.0.0.1:9121/metrics\n"
        ),
        Some(45678),
        "must parse exact listening line"
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-port-race-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let rt = build_rt();

    // Sibling listener occupying a port (simulates another test grabbing a
    // probe-dropped port before the expanse-kv subprocess binds it).
    let sibling = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_port = sibling.local_addr().unwrap().port();
    let sibling_handle = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = sibling.accept() {
            // Drain the incoming RESP request before closing so the kernel
            // sends a clean FIN (EOF) rather than RST on unread data, matching
            // a sibling HTTP/RESP listener closing the connection.
            let mut sink = [0u8; 64];
            let _ = std::io::Read::read(&mut stream, &mut sink);
            drop(stream);
        }
        // Keep the listener bound until after spawn_ephemeral binds its own port.
        sibling
    });

    // (a) Old probe-drop pattern: child fails to bind occupied_port, while
    // client connect succeeds against the wrong listener and hits EOF.
    let occupied_str = occupied_port.to_string();
    let mut collided = SubprocessGuard::spawn(
        bin,
        &["serve", "--bind", "127.0.0.1", "--port", &occupied_str],
        tmp_dir.join("collided.stderr"),
        occupied_port,
        "collided",
    );
    let collided_status = collided.child.wait().expect("wait for collided child");
    assert!(
        !collided_status.success(),
        "expected child bound to occupied port {occupied_port} to exit non-zero"
    );
    rt.block_on(async {
        let mut wrong_peer = TcpStream::connect(("127.0.0.1", occupied_port))
            .await
            .expect("sibling listener must still accept on occupied port");
        wrong_peer.write_all(&encode_cmd(&[b"PING"])).await.unwrap();
        let mut buf = [0u8; 64];
        let n = wrong_peer.read(&mut buf).await.unwrap();
        assert_eq!(
            n, 0,
            "wrong peer should close with EOF rather than returning +PONG"
        );
    });
    drop(collided);

    // (b) spawn_ephemeral (--port 0): binds its own distinct port while the
    // sibling listener is still alive, answers +PONG, and refuses connections
    // after kill_and_wait().
    let mut guard =
        SubprocessGuard::spawn_ephemeral(bin, &[], tmp_dir.join("ephemeral.stderr"), "ephemeral");
    let bound_port = guard.port();
    assert_ne!(
        bound_port, occupied_port,
        "spawn_ephemeral must bind a distinct port from the occupied sibling port"
    );

    rt.block_on(async {
        let mut client = TcpStream::connect(("127.0.0.1", bound_port))
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "{}",
                    guard.format_diagnostics(
                        None,
                        &format!("connect to ephemeral port failed: {e}")
                    )
                )
            });
        let r = guard.send_and_recv(&mut client, &[b"PING"], None).await;
        assert_eq!(
            r,
            b"+PONG\r\n",
            "{}",
            guard.format_diagnostics(None, &format!("unexpected PING reply: {r:?}"))
        );
    });

    guard.kill_and_wait();
    rt.block_on(async {
        let res = TcpStream::connect(("127.0.0.1", bound_port)).await;
        assert!(
            res.is_err(),
            "ephemeral port {bound_port} must refuse connections after child SIGKILL"
        );
    });

    let sibling = sibling_handle.join().expect("sibling thread panicked");
    drop(sibling);
    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

#[test]
fn tcp_aof_eviction_sigkill_recovery_across_fsync_policies() {
    use expanse_kv_engine::{EngineConfig, EvictionPolicy};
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
        let stderr_path = tmp_dir.join(format!("sigkill_{fsync_str}.stderr"));
        let mut guard = SubprocessGuard::spawn_ephemeral(
            bin,
            &[
                "--maxmemory",
                "16384",
                "--eviction",
                "allkeys-lru",
                "--aof",
                aof_path.to_str().unwrap(),
                "--fsync",
                fsync_str,
            ],
            stderr_path,
            fsync_str,
        );
        let port = guard.port();
        assert_ne!(port, 0, "ephemeral port must be non-zero");

        let addr = format!("127.0.0.1:{port}");
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut client = rt.block_on(async {
            loop {
                match TcpStream::connect(&addr).await {
                    Ok(s) => break s,
                    Err(_) if Instant::now() < deadline => {
                        tokio::task::yield_now().await;
                    }
                    Err(e) => panic!(
                        "{}",
                        guard.format_diagnostics(
                            None,
                            &format!("server did not start in time: {e}")
                        )
                    ),
                }
            }
        });

        let val = vec![b'k'; 512];
        let count: u32 = if fsync_str == "always" { 45 } else { 80 };
        let last_key = format!("sk:{fsync_str}:{:03}", count - 1).into_bytes();

        rt.block_on(async {
            for i in 0..count {
                let k = format!("sk:{fsync_str}:{i:03}").into_bytes();
                let r = guard
                    .send_and_recv(&mut client, &[b"SET", &k, &val], Some(i))
                    .await;
                assert_eq!(
                    r,
                    b"+OK\r\n",
                    "{}",
                    guard.format_diagnostics(Some(i), &format!("unexpected reply: {r:?}"))
                );
            }
        });
        drop(client);

        // Hard-kill the server process (`SIGKILL` on Unix).
        guard.kill_and_wait();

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
    let stderr_path = tmp_dir.join("appendonly.stderr");
    let mut guard = SubprocessGuard::spawn_ephemeral(
        bin,
        &["--aof", aof_path.to_str().unwrap(), "--fsync", "no"],
        stderr_path,
        "no",
    );
    let port = guard.port();
    assert_ne!(port, 0, "ephemeral port must be non-zero");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut client = rt.block_on(async {
        let mut last_err = None;
        for _ in 0..100 {
            match TcpStream::connect(("127.0.0.1", port)).await {
                Ok(s) => return s,
                Err(e) => {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
        panic!(
            "{}",
            guard.format_diagnostics(
                None,
                &format!("expanse-kv subprocess failed to listen: {last_err:?}")
            )
        );
    });

    rt.block_on(async {
        let r = guard
            .send_and_recv(
                &mut client,
                &[b"SET", b"idle_no_key", b"idle_no_val"],
                Some(0),
            )
            .await;
        assert_eq!(
            r,
            b"+OK\r\n",
            "{}",
            guard.format_diagnostics(Some(0), &format!("unexpected reply: {r:?}"))
        );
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
        "{}",
        guard.format_diagnostics(
            Some(0),
            "idle --fsync no server did not flush buffered write within 5 s"
        )
    );

    // Hard-kill the server process (SIGKILL on Unix).
    guard.kill_and_wait();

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

/// Real-process immediate `SIGKILL` durability gate for Redesign D (`#139`, `#84`):
/// across both `--fsync everysec` and `--fsync no` (3 kill points per mode,
/// 6 total), 4 concurrent TCP connections send pipelined `SET` batches well
/// below the legacy 256 KiB `BufWriter` threshold and `SIGKILL` the server
/// immediately (`0 ms` post-ack wait) after receiving `+OK\r\n`. Every
/// acknowledged write MUST survive in the OS page cache and replay cleanly
/// with `0` acknowledged writes lost.
#[test]
fn sigkill_zero_acked_write_loss_under_everysec_and_no() {
    use expanse_kv_engine::{EngineConfig, EvictionPolicy};
    use std::time::{Duration, Instant};

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-sigkill-zero-loss-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let rt = build_rt();

    // 3 kill points per fsync mode (6 total):
    // - cycle 0: small single-command writes (10/conn * 4 = 40, ~1.4 KiB)
    // - cycle 1: pipelined batches (50/conn * 4 = 200, ~7.5 KiB)
    // - cycle 2: mixed larger values (20/conn * 4 = 80, ~24 KiB)
    let cycles: &[(usize, usize, usize)] = &[(10, 1, 8), (50, 10, 16), (20, 5, 256)];

    for fsync_str in ["everysec", "no"] {
        for (cycle_idx, &(per_conn, pipe_depth, val_len)) in cycles.iter().enumerate() {
            let aof_path = tmp_dir.join(format!("sigkill_{fsync_str}_c{cycle_idx}.aof"));
            let stderr_path = tmp_dir.join(format!("sigkill_{fsync_str}_c{cycle_idx}.stderr"));
            let mut guard = SubprocessGuard::spawn_ephemeral(
                bin,
                &["--aof", aof_path.to_str().unwrap(), "--fsync", fsync_str],
                stderr_path,
                fsync_str,
            );
            let port = guard.port();
            assert_ne!(port, 0, "ephemeral port must be non-zero");

            let addr = format!("127.0.0.1:{port}");
            let deadline = Instant::now() + Duration::from_secs(10);
            rt.block_on(async {
                loop {
                    match TcpStream::connect(&addr).await {
                        Ok(_) => break,
                        Err(_) if Instant::now() < deadline => {
                            tokio::task::yield_now().await;
                        }
                        Err(e) => panic!(
                            "{}",
                            guard.format_diagnostics(
                                None,
                                &format!("server did not start in time: {e}")
                            )
                        ),
                    }
                }
            });

            // Run 4 concurrent TCP connections sending pipelined SET batches.
            let num_conns = 4usize;
            let val_payload = vec![b'x'; val_len];
            let batch_err: Option<(Option<u32>, String)> = rt.block_on(async {
                let mut tasks = Vec::with_capacity(num_conns);
                for c in 0..num_conns {
                    let addr_c = addr.clone();
                    let val_c = val_payload.clone();
                    tasks.push(tokio::spawn(async move {
                        let mut stream = TcpStream::connect(&addr_c).await.map_err(|e| {
                            (
                                None,
                                format!("conn {c} connect failed under {fsync_str} cycle {cycle_idx}: {e}"),
                            )
                        })?;
                        let mut sent = 0usize;
                        while sent < per_conn {
                            let batch = pipe_depth.min(per_conn - sent);
                            let mut req = Vec::with_capacity(batch * (32 + val_c.len()));
                            for j in 0..batch {
                                let idx = sent + j;
                                let key = format!("sk:{fsync_str}:c{cycle_idx}:t{c}:k{idx:04}");
                                req.extend_from_slice(
                                    format!(
                                        "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n",
                                        key.len(),
                                        key,
                                        val_c.len()
                                    )
                                    .as_bytes(),
                                );
                                req.extend_from_slice(&val_c);
                                req.extend_from_slice(b"\r\n");
                            }
                            stream.write_all(&req).await.map_err(|e| {
                                (
                                    Some(sent as u32),
                                    format!("conn {c} write_all failed under {fsync_str} cycle {cycle_idx}: {e}"),
                                )
                            })?;
                            let mut resp = vec![0u8; batch * 5];
                            stream.read_exact(&mut resp).await.map_err(|e| {
                                (
                                    Some(sent as u32),
                                    format!("conn {c} read_exact failed under {fsync_str} cycle {cycle_idx}: {e}"),
                                )
                            })?;
                            if !resp.as_chunks::<5>().0.iter().all(|chunk| chunk == b"+OK\r\n") {
                                return Err((
                                    Some(sent as u32),
                                    format!(
                                        "conn {c} unexpected pipelined reply under {fsync_str} cycle {cycle_idx}: {:?}",
                                        String::from_utf8_lossy(&resp)
                                    ),
                                ));
                            }
                            sent += batch;
                        }
                        Ok::<(), (Option<u32>, String)>(())
                    }));
                }
                let mut first_err = None;
                for t in tasks {
                    match t.await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            if first_err.is_none() {
                                first_err = Some(err);
                            }
                        }
                        Err(e) => {
                            if first_err.is_none() {
                                first_err = Some((None, format!("client task join error: {e}")));
                            }
                        }
                    }
                }
                first_err
            });
            assert!(
                batch_err.is_none(),
                "{}",
                batch_err
                    .map(|(set_idx, detail)| guard.format_diagnostics(set_idx, &detail))
                    .unwrap_or_default()
            );

            // Immediate SIGKILL (0 ms post-ack wait).
            guard.kill_and_wait();
            assert!(
                std::fs::metadata(&aof_path)
                    .expect("AOF file must exist after SIGKILL")
                    .len()
                    > 0,
                "AOF file must be non-empty after immediate SIGKILL under --fsync {fsync_str} cycle {cycle_idx}"
            );

            // Replay AOF and assert ZERO acknowledged writes lost.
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
                .unwrap_or_else(|e| {
                    panic!("SIGKILL replay failed under {fsync_str} cycle {cycle_idx}: {e}")
                });

            let mut missing = 0usize;
            for c in 0..num_conns {
                for idx in 0..per_conn {
                    let key = format!("sk:{fsync_str}:c{cycle_idx}:t{c}:k{idx:04}");
                    if replayed.engine.get(key.as_bytes()).unwrap().as_deref()
                        != Some(val_payload.as_slice())
                    {
                        missing += 1;
                    }
                }
            }
            assert_eq!(
                missing,
                0,
                "lost {missing}/{} acknowledged writes after immediate SIGKILL under --fsync {fsync_str} cycle {cycle_idx}",
                num_conns * per_conn
            );
        }
    }

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

/// Real TLS 1.3 + immediate `SIGKILL` parity test for `finalize_batch_aof`
/// (`#139`, `#84`): pipelined `SET` commands over TLS (`handle_resp_conn`)
/// MUST flush their AOF bytes to the OS page cache before encrypted `+OK\r\n`
/// replies leave the server so immediate `SIGKILL` (`0 ms` wait) loses `0`
/// acknowledged writes.
#[test]
fn tls_finalize_batch_aof_survives_sigkill() {
    use expanse_kv_engine::{EngineConfig, EvictionPolicy};
    use rustls::RootCertStore;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName};
    use std::process::Command;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio_rustls::TlsConnector;

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-tls-aof-sigkill-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let ca_key = tmp_dir.join("ca.key");
    let ca_cert = tmp_dir.join("ca.pem");
    let cert_path = tmp_dir.join("cert.pem");
    let key_path = tmp_dir.join("key.pem");
    let csr_path = tmp_dir.join("server.csr");
    let ext_path = tmp_dir.join("ext.cnf");
    let aof_path = tmp_dir.join("tls_sigkill.aof");
    let stderr_path = tmp_dir.join("tls_sigkill.stderr");

    std::fs::write(
        &ext_path,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();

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
            "/CN=expanse-kv-tls-sigkill-ca",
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

    let mut guard = SubprocessGuard::spawn_ephemeral(
        bin,
        &[
            "--tls-cert",
            cert_path.to_str().unwrap(),
            "--tls-key",
            key_path.to_str().unwrap(),
            "--aof",
            aof_path.to_str().unwrap(),
            "--fsync",
            "everysec",
        ],
        stderr_path,
        "tls-everysec",
    );
    let port = guard.port();
    assert_ne!(port, 0, "ephemeral port must be non-zero");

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

    let count = 40usize;
    let addr = format!("127.0.0.1:{port}");
    let rt = build_rt();
    rt.block_on(async {
        let deadline = Instant::now() + Duration::from_secs(10);
        let tcp = loop {
            match TcpStream::connect(&addr).await {
                Ok(s) => break s,
                Err(_) if Instant::now() < deadline => {
                    tokio::task::yield_now().await;
                }
                Err(e) => panic!(
                    "{}",
                    guard.format_diagnostics(
                        None,
                        &format!("TLS server did not start in time: {e}")
                    )
                ),
            }
        };
        let server_name = ServerName::try_from("localhost").unwrap().to_owned();
        let mut tls = connector
            .connect(server_name, tcp)
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "{}",
                    guard.format_diagnostics(None, &format!("TLS handshake failed: {e}"))
                )
            });

        let mut req = Vec::with_capacity(count * 48);
        for i in 0..count {
            let k = format!("tls:k:{i:03}");
            let v = format!("tls:v:{i:03}");
            req.extend_from_slice(
                format!(
                    "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                    k.len(),
                    k,
                    v.len(),
                    v
                )
                .as_bytes(),
            );
        }
        tls.write_all(&req).await.unwrap_or_else(|e| {
            panic!(
                "{}",
                guard.format_diagnostics(Some(0), &format!("TLS write_all failed: {e}"))
            )
        });
        tls.flush().await.unwrap_or_else(|e| {
            panic!(
                "{}",
                guard.format_diagnostics(Some(0), &format!("TLS flush failed: {e}"))
            )
        });

        let mut resp = vec![0u8; count * 5];
        tls.read_exact(&mut resp).await.unwrap_or_else(|e| {
            panic!(
                "{}",
                guard.format_diagnostics(Some(0), &format!("TLS read_exact failed: {e}"))
            )
        });
        assert!(
            resp.as_chunks::<5>().0.iter().all(|c| c == b"+OK\r\n"),
            "{}",
            guard.format_diagnostics(
                Some(0),
                &format!(
                    "unexpected TLS pipelined reply: {:?}",
                    String::from_utf8_lossy(&resp)
                )
            )
        );
    });

    // Immediate SIGKILL (0 ms post-ack wait).
    guard.kill_and_wait();
    assert!(
        std::fs::metadata(&aof_path)
            .expect("TLS AOF file must exist after SIGKILL")
            .len()
            > 0,
        "TLS AOF file must be non-empty after immediate SIGKILL"
    );

    // Replay AOF and assert every TLS-acknowledged write survived.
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
        .expect("TLS SIGKILL replay failed");
    let mut missing = 0usize;
    for i in 0..count {
        let k = format!("tls:k:{i:03}");
        let v = format!("tls:v:{i:03}");
        if replayed.engine.get(k.as_bytes()).unwrap().as_deref() != Some(v.as_bytes()) {
            missing += 1;
        }
    }
    assert_eq!(
        missing, 0,
        "lost {missing}/{count} TLS-acknowledged writes after immediate SIGKILL"
    );

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}

/// End-to-end test of `server.rs` `begin_batch`/`end_batch`, worker-thread
/// flush, and `EXPANSE_BATCH_TELEMETRY_PATH` NDJSON dump on clean `SIGTERM`
/// End-to-end TCP server test verifying `EXPANSE_BATCH_TELEMETRY_PATH` dumps
/// valid per-batch NDJSON records plus `_meta` (with `epoch_unix_ns`) on clean
/// `SIGTERM` shutdown (`#117`, active only under `--features diag-batch-telemetry`).
/// Note: covers TCP connections only (not TLS).
#[cfg(all(unix, feature = "diag-batch-telemetry"))]
#[test]
fn diag_batch_telemetry_server_e2e_dumps_ndjson_on_shutdown() {
    use std::time::{Duration, Instant};

    let tmp_dir = std::env::temp_dir().join(format!(
        "expanse-kv-diag-e2e-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let aof_path = tmp_dir.join("e2e.aof");
    let telemetry_path = tmp_dir.join("e2e.ndjson");

    let bin = env!("CARGO_BIN_EXE_expanse-kv");
    let mut child = std::process::Command::new(bin)
        .args([
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--aof",
            aof_path.to_str().unwrap(),
            "--fsync",
            "everysec",
        ])
        .env("EXPANSE_BATCH_TELEMETRY_PATH", &telemetry_path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn expanse-kv with diag-batch-telemetry");

    let stderr = child.stderr.take().expect("piped stderr");
    let (port_tx, port_rx) = std::sync::mpsc::channel::<u16>();
    let drain_handle = std::thread::spawn(move || {
        use std::io::BufRead;
        let mut reader = std::io::BufReader::new(stderr);
        let mut line = String::new();
        let mut sent = false;
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if !sent && let Some(p) = parse_listening_port_from_stderr(line.as_bytes()) {
                let _ = port_tx.send(p);
                sent = true;
            }
            line.clear();
        }
    });
    let port = port_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("server did not report listening port within 10 s");

    let rt = build_rt();
    rt.block_on(async {
        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        assert_eq!(
            send_and_recv(&mut client, &[b"SET", b"e2e:k", b"v1"]).await,
            b"+OK\r\n"
        );
        assert_eq!(
            send_and_recv(&mut client, &[b"GET", b"e2e:k"]).await,
            b"$2\r\nv1\r\n"
        );
    });

    // Clean SIGTERM shutdown triggers worker join -> dump_to_env_path().
    let pid_str = child.id().to_string();
    let kill_status = std::process::Command::new("kill")
        .args(["-TERM", &pid_str])
        .status()
        .expect("send SIGTERM");
    assert!(kill_status.success(), "kill -TERM failed");
    let shutdown_deadline = Instant::now() + Duration::from_secs(10);
    let exit_status = loop {
        if let Some(status) = child.try_wait().expect("poll child exit status") {
            break status;
        }
        if Instant::now() >= shutdown_deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("expanse-kv did not exit within 10 s after SIGTERM");
        }
        std::thread::yield_now();
    };
    let _ = drain_handle.join();
    assert!(
        exit_status.success(),
        "expected clean exit after SIGTERM, got {exit_status}"
    );

    let raw = std::fs::read_to_string(&telemetry_path)
        .expect("telemetry NDJSON file must exist after clean SIGTERM shutdown");
    let lines: Vec<&str> = raw.lines().collect();
    assert!(
        lines.len() >= 3,
        "expected >= 2 batch lines + 1 _meta line, got {}",
        lines.len()
    );
    let parse_u64 = |line: &str, field: &str| -> u64 {
        let needle = format!("\"{field}\":");
        let start = line
            .find(&needle)
            .unwrap_or_else(|| panic!("missing {field} in {line}"))
            + needle.len();
        let rest = &line[start..];
        let end = rest.find([',', '}']).unwrap_or(rest.len());
        rest[..end].parse::<u64>().unwrap()
    };
    let meta = lines.last().unwrap();
    assert!(
        meta.contains("\"_meta\":true"),
        "missing _meta line: {meta}"
    );
    assert_eq!(parse_u64(meta, "dropped_records"), 0);
    assert_eq!(parse_u64(meta, "written_records"), (lines.len() - 1) as u64);
    assert!(
        parse_u64(meta, "epoch_unix_ns") > 0,
        "expected non-zero epoch_unix_ns in _meta: {meta}"
    );
    let mut total_cmds = 0u64;
    for rec in &lines[..lines.len() - 1] {
        let dur = parse_u64(rec, "duration_ns");
        let start = parse_u64(rec, "start_ns");
        let end = parse_u64(rec, "end_ns");
        assert_eq!(dur, end - start);
        total_cmds += parse_u64(rec, "cmds");
    }
    assert_eq!(total_cmds, 2, "expected SET + GET = 2 recorded cmds");

    std::fs::remove_dir_all(&tmp_dir).unwrap();
}
