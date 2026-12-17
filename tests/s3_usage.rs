//! Exercise the private usage scan through its only public entry point: the CLI.
use std::{
    io::{Read, Write},
    net::TcpListener,
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

fn page(objects: &[(&str, u64)], next: Option<&str>) -> String {
    let contents = objects.iter().map(|(key, size)| format!(
        "<Contents><Key>{key}</Key><ETag>&quot;test&quot;</ETag><Size>{size}</Size></Contents>"
    )).collect::<String>();
    let token = next.map_or(String::new(), |next| {
        format!("<NextContinuationToken>{next}</NextContinuationToken>")
    });
    format!(
        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>{}</IsTruncated>{contents}{token}</ListBucketResult>",
        next.is_some()
    )
}

fn run_usage(pages: Vec<String>, max_objects: usize) -> (Output, Vec<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let mut requests = Vec::new();
        for body in pages {
            let deadline = Instant::now() + Duration::from_secs(15);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "CLI did not request a LIST page");
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("accept failed: {error}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.ends_with(b"\r\n\r\n") {
                let count = stream.read(&mut buffer).unwrap();
                assert!(count > 0);
                request.extend_from_slice(&buffer[..count]);
                assert!(request.len() < 65536);
            }
            requests.push(String::from_utf8(request).unwrap());
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
        requests
    });
    let output = Command::new(env!("CARGO_BIN_EXE_simultafs"))
        .args([
            "s3",
            "usage",
            "--bucket",
            "test",
            "--region",
            "us-east-1",
            "--endpoint-url",
            &endpoint,
            "--force-path-style",
            "--prefix",
            "unit/",
            "--max-objects",
            &max_objects.to_string(),
            "--timeout-seconds",
            "5",
        ])
        .env("S3_ACCESS_KEY_ID", "usage-test-key")
        .env("S3_SECRET_ACCESS_KEY", "usage-test-secret")
        .env_remove("S3_SESSION_TOKEN")
        .env("RUST_LOG", "off")
        .output()
        .unwrap();
    (output, server.join().unwrap())
}

#[test]
fn usage_cli_sums_paginated_list_sizes_without_object_gets_or_writes() {
    let (output, requests) = run_usage(
        vec![
            page(&[("unit/a", 17), ("unit/b", 29)], Some("next")),
            page(&[("unit/c", 11)], None),
        ],
        3,
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("Current listed objects: 3\nCurrent listed bytes: 57\n"));
    assert!(stdout.contains("Scanned at Unix seconds:"));
    assert!(!stdout.contains("cached"));
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert!(request.starts_with("GET /test/?"));
        assert!(request.contains("list-type=2"));
        assert!(request.contains("prefix=unit%2F"));
        assert!(request.contains("max-keys=1000"));
        assert!(request.contains("AWS4-HMAC-SHA256"));
    }
    assert!(requests[1].contains("continuation-token=next"));
}

#[test]
fn usage_cli_rejects_object_limits_without_printing_partial_totals() {
    let (output, _) = run_usage(vec![page(&[("unit/a", 17), ("unit/b", 29)], None)], 1);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("usage inventory exceeds object limit")
    );
}

#[test]
fn usage_cli_rejects_pagination_cycles() {
    let (output, _) = run_usage(
        vec![
            page(&[("unit/a", 1)], Some("first")),
            page(&[("unit/b", 1)], Some("second")),
            page(&[("unit/c", 1)], Some("first")),
        ],
        100,
    );
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("usage pagination repeated a token"));
}

#[test]
fn usage_cli_sums_sixteen_eib_across_pages() {
    // Synthetic signed 64-bit LIST sizes exercise the aggregate byte boundary.
    let big = i64::MAX as u64;
    let (output, _) = run_usage(
        vec![
            page(&[("unit/a", big), ("unit/b", big)], Some("next")),
            page(&[("unit/c", 2)], None),
        ],
        3,
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("Current listed bytes: 18446744073709551616\n")
    );
}
