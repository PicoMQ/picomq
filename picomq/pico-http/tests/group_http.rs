mod common;

use std::net::SocketAddr;

use picomq_auth::{
    Access, AccessToken, Audience, ReadWrite, ResourceSet, Scope, TokenRecord, TokenStore,
};
use picomq_http::{HttpProtocol, RoutingMode, ServeOptions, serve};
use picomq_listener::Listener;
use picomq_server::{CommittedOffset, CreateCommand, OffsetCommit, Partition, PicoNode};
use reqwest::Client;
use serde_json::{Value, json};

async fn create(client: &Client, base: &str, stream: &str) {
    let response = client.put(format!("{base}{stream}")).send().await.unwrap();
    assert_eq!(response.status(), 201);
}

async fn join(client: &Client, base: &str, group: &str, body: Value) -> (u16, Value) {
    let response = client
        .post(format!("{base}/_groups/{group}/members"))
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap())
}

fn sorted(values: &Value) -> Vec<String> {
    let mut out: Vec<String> = values
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn members_join_heartbeat_commit_and_leave() {
    let server = common::picomq_server().await;
    let base = server.base_url.clone();
    let client = Client::new();
    for stream in ["/jobs/a", "/jobs/b"] {
        create(&client, &base, stream).await;
    }

    let (status, first) = join(
        &client,
        &base,
        "workers",
        json!({
            "clientId": "w1",
            "subscription": ["/jobs/a", "/jobs/b"],
            "sessionTimeoutMs": 10_000,
            "rebalanceTimeoutMs": 2_000,
        }),
    )
    .await;
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["generation"], 1);
    assert_eq!(sorted(&first["assignment"]), ["/jobs/a", "/jobs/b"]);
    let member1 = first["memberId"].as_str().unwrap().to_owned();
    assert_eq!(first["members"], json!([member1]));

    let rejoin = {
        let client = client.clone();
        let base = base.clone();
        let member1 = member1.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            join(
                &client,
                &base,
                "workers",
                json!({
                    "memberId": member1,
                    "clientId": "w1",
                    "subscription": ["/jobs/a", "/jobs/b"],
                    "sessionTimeoutMs": 10_000,
                }),
            )
            .await
        })
    };
    let (status, second) = join(
        &client,
        &base,
        "workers",
        json!({
            "clientId": "w2",
            "subscription": ["/jobs/a", "/jobs/b"],
            "sessionTimeoutMs": 10_000,
        }),
    )
    .await;
    let (_, rejoined) = rejoin.await.unwrap();
    assert_eq!(status, 200, "{second}");
    assert_eq!(second["generation"], 2);
    assert_eq!(rejoined["generation"], 2);
    let mut all = sorted(&second["assignment"]);
    all.extend(sorted(&rejoined["assignment"]));
    all.sort();
    assert_eq!(all, ["/jobs/a", "/jobs/b"]);
    let member2 = second["memberId"].as_str().unwrap().to_owned();

    let beat = client
        .post(format!(
            "{base}/_groups/workers/members/{member2}/heartbeat"
        ))
        .json(&json!({ "generation": 2 }))
        .send()
        .await
        .unwrap();
    assert_eq!(beat.status(), 204);
    let stale = client
        .post(format!(
            "{base}/_groups/workers/members/{member2}/heartbeat"
        ))
        .json(&json!({ "generation": 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), 409);
    assert_eq!(
        stale.json::<Value>().await.unwrap()["error"],
        "illegal_generation"
    );

    let current = client
        .get(format!(
            "{base}/_groups/workers/members/{member2}?generation=2"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(current.status(), 200);
    assert_eq!(
        current.json::<Value>().await.unwrap()["assignment"],
        second["assignment"]
    );

    let owned = second["assignment"][0].as_str().unwrap();
    let commit = client
        .put(format!("{base}/_groups/workers/offsets"))
        .json(&json!({
            "memberId": member2,
            "generation": 2,
            "offsets": { owned: { "position": 7, "metadata": "batch-1" } },
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(commit.status(), 204);
    let fenced = client
        .put(format!("{base}/_groups/workers/offsets"))
        .json(&json!({
            "memberId": member2,
            "generation": 1,
            "offsets": { owned: { "position": 8 } },
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(fenced.status(), 409);

    let fetched: Value = client
        .get(format!("{base}/_groups/workers/offsets?stream={owned}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["offsets"][owned]["position"], 7);
    assert_eq!(fetched["offsets"][owned]["metadata"], "batch-1");
    let all: Value = client
        .get(format!("{base}/_groups/workers/offsets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(all["offsets"].as_object().unwrap().len(), 1);

    let described: Value = client
        .get(format!("{base}/_groups/workers"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(described["state"], "Stable");
    assert_eq!(described["generation"], 2);
    assert_eq!(described["members"].as_array().unwrap().len(), 2);
    let listed: Value = client
        .get(format!("{base}/_groups"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["items"], serde_json::json!(["workers"]));

    let left = client
        .delete(format!("{base}/_groups/workers/members/{member2}"))
        .send()
        .await
        .unwrap();
    assert_eq!(left.status(), 204);
    let after_leave = client
        .post(format!(
            "{base}/_groups/workers/members/{member1}/heartbeat"
        ))
        .json(&json!({ "generation": 2 }))
        .send()
        .await
        .unwrap();
    assert_eq!(after_leave.status(), 409);
    assert_eq!(
        after_leave.json::<Value>().await.unwrap()["error"],
        "rebalance_in_progress"
    );
    let gone = client
        .delete(format!("{base}/_groups/workers/members/{member2}"))
        .send()
        .await
        .unwrap();
    assert_eq!(gone.status(), 404);

    let missing = client
        .get(format!("{base}/_groups/nobody"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    let reserved = client
        .put(format!("{base}/_groups/x"))
        .send()
        .await
        .unwrap();
    assert_ne!(reserved.status(), 201);
}

#[tokio::test]
async fn bad_requests_are_rejected() {
    let server = common::picomq_server().await;
    let base = server.base_url.clone();
    let client = Client::new();

    let (status, body) = join(&client, &base, "g", json!({ "clientId": "w" })).await;
    assert_eq!(status, 400);
    assert_eq!(body["error"], "bad_request");
    let (status, _) = join(&client, &base, "g", json!({ "subscription": [1] })).await;
    assert_eq!(status, 400);
    let (status, _) = join(
        &client,
        &base,
        "g",
        json!({ "subscription": ["/a"], "sessionTimeoutMs": 1 }),
    )
    .await;
    assert_eq!(status, 400);

    let commit = client
        .put(format!("{base}/_groups/g/offsets"))
        .json(&json!({ "offsets": { "/a": { "position": -1 } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(commit.status(), 400);
    let half_fenced = client
        .put(format!("{base}/_groups/g/offsets"))
        .json(&json!({ "memberId": "m", "offsets": { "/a": { "position": 1 } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(half_fenced.status(), 400);

    let undecodable = client
        .get(format!("{base}/_groups/g/offsets?stream=%ff"))
        .send()
        .await
        .unwrap();
    assert_eq!(undecodable.status(), 400);
}

fn read_scope(prefix: &str, groups: &str, auto_prefix: bool) -> Scope {
    Scope {
        streams: ResourceSet::prefix(prefix),
        groups: ResourceSet::prefix(groups),
        access: Access {
            stream: ReadWrite::read_only(),
            group: ReadWrite::read_only(),
            ..Access::default()
        },
        audiences: [Audience::Pico].into(),
        auto_prefix,
        ..Scope::default()
    }
}

async fn issue(node: &PicoNode, id: &str, scope: Scope) -> String {
    let (token, verifier) = AccessToken::issue(id).unwrap();
    node.tokens()
        .store()
        .put_if_absent(TokenRecord {
            id: token.id.clone(),
            verifier,
            scope,
            created_at_ms: 1,
            issued_by: String::new(),
        })
        .await
        .unwrap();
    token.render()
}

async fn gated(scope: Scope) -> (picomq_http::RunningServer, String) {
    let node = common::start_node().await;
    let wire = issue(&node, "it/consumer", scope).await;
    node.topics()
        .create(picomq_server::CreateCommand::new(
            "/acct/orders",
            "text/plain",
        ))
        .await
        .unwrap();
    let server = serve(
        node.clone(),
        Listener::bind(
            picomq_metrics::ListenerKind::Stream,
            SocketAddr::from(([127, 0, 0, 1], 0)),
            1024,
            None,
        )
        .unwrap(),
        None,
        ServeOptions {
            protocol: HttpProtocol::Pico,
            routing_mode: RoutingMode::LocalAlways,
            authorizer: Some(node.authorizer()),
            ..Default::default()
        },
    )
    .await;
    (server, wire)
}

#[tokio::test]
async fn group_routes_require_the_group_and_read_on_the_streams() {
    let (server, wire) = gated(read_scope("/acct/", "g", false)).await;
    let base = format!("http://{}", server.local_addr());
    let client = Client::new();

    let anonymous = client
        .post(format!("{base}/_groups/g/members"))
        .json(&json!({ "subscription": ["/acct/orders"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);

    let denied = client
        .post(format!("{base}/_groups/g/members"))
        .bearer_auth(&wire)
        .json(&json!({ "subscription": ["/acct/orders", "/other"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 403);

    let other_group = client
        .post(format!("{base}/_groups/other/members"))
        .bearer_auth(&wire)
        .json(&json!({ "subscription": ["/acct/orders"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(other_group.status(), 403);

    let joined: Value = client
        .post(format!("{base}/_groups/g/members"))
        .bearer_auth(&wire)
        .json(&json!({ "subscription": ["/acct/orders"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(joined["assignment"], json!(["/acct/orders"]));
    let member = joined["memberId"].as_str().unwrap();
    let fence = |offsets: Value| {
        json!({
            "offsets": offsets,
            "memberId": member,
            "generation": joined["generation"],
        })
    };

    let commit = client
        .put(format!("{base}/_groups/g/offsets"))
        .bearer_auth(&wire)
        .json(&fence(json!({ "/acct/orders": { "position": 3 } })))
        .send()
        .await
        .unwrap();
    assert_eq!(commit.status(), 204);
    let elsewhere = client
        .put(format!("{base}/_groups/g/offsets"))
        .bearer_auth(&wire)
        .json(&json!({ "offsets": { "/other": { "position": 3 } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(elsewhere.status(), 403);
    let other_offsets = client
        .put(format!("{base}/_groups/other/offsets"))
        .bearer_auth(&wire)
        .json(&json!({ "offsets": { "/acct/orders": { "position": 3 } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(other_offsets.status(), 403);

    let beat = client
        .post(format!("{base}/_groups/g/members/{member}/heartbeat"))
        .bearer_auth(&wire)
        .json(&json!({ "generation": 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(beat.status(), 204);

    let describe = |group: &str| {
        client
            .get(format!("{base}/_groups/{group}"))
            .bearer_auth(&wire)
            .send()
    };
    assert_eq!(describe("g").await.unwrap().status(), 200);
    assert_eq!(describe("other").await.unwrap().status(), 403);
}

#[tokio::test]
async fn empty_bodies_are_refused() {
    let (server, wire) = gated(read_scope("/acct/", "g", false)).await;
    let base = format!("http://{}", server.local_addr());
    let client = Client::new();

    let unsubscribed = client
        .post(format!("{base}/_groups/g/members"))
        .bearer_auth(&wire)
        .json(&json!({ "subscription": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(unsubscribed.status(), 400);

    let nothing = client
        .put(format!("{base}/_groups/g/offsets"))
        .bearer_auth(&wire)
        .json(&json!({ "offsets": {} }))
        .send()
        .await
        .unwrap();
    assert_eq!(nothing.status(), 400);
}

#[tokio::test]
async fn auto_prefix_scopes_see_relative_names() {
    let (server, wire) = gated(read_scope("/acct/", "acct/", true)).await;
    let base = format!("http://{}", server.local_addr());
    let client = Client::new();

    let joined: Value = client
        .post(format!("{base}/_groups/g/members"))
        .bearer_auth(&wire)
        .json(&json!({ "subscription": ["orders"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(joined["assignment"], json!(["orders"]));

    let commit = client
        .put(format!("{base}/_groups/g/offsets"))
        .bearer_auth(&wire)
        .json(&json!({
            "offsets": { "orders": { "position": 11 } },
            "memberId": joined["memberId"],
            "generation": joined["generation"],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(commit.status(), 204);
    let fetched: Value = client
        .get(format!("{base}/_groups/g/offsets"))
        .bearer_auth(&wire)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        fetched["offsets"],
        json!({ "orders": { "position": 11, "metadata": null } })
    );
    let topic = server
        .node()
        .topics()
        .get("/acct/orders")
        .await
        .unwrap()
        .unwrap();
    let stored = server
        .node()
        .groups()
        .fetch_offsets(None, "acct/g", None)
        .await
        .unwrap();
    assert_eq!(
        stored[&picomq_server::Partition::new(topic.id, 0)].position,
        11
    );
}

#[tokio::test]
async fn auto_prefix_tenants_get_separate_groups() {
    let (server, first) = gated(read_scope("/acct/", "acct/", true)).await;
    let second = issue(
        &server.node(),
        "it/second",
        read_scope("/other/", "other/", true),
    )
    .await;
    server
        .node()
        .topics()
        .create(CreateCommand::new("/other/orders", "text/plain"))
        .await
        .unwrap();
    let base = format!("http://{}", server.local_addr());
    let client = Client::new();

    for wire in [&first, &second] {
        let joined = client
            .post(format!("{base}/_groups/workers/members"))
            .bearer_auth(wire)
            .json(&json!({ "subscription": ["orders"] }))
            .send()
            .await
            .unwrap();
        assert_eq!(joined.status(), 200);
    }

    let groups: Vec<String> = server
        .node()
        .groups()
        .list(None, "", None, 100)
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(groups, ["acct/workers", "other/workers"]);

    let listed: Value = client
        .get(format!("{base}/_groups"))
        .bearer_auth(&first)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["items"], json!(["workers"]));
    assert_eq!(listed["next"], Value::Null);
}

#[tokio::test]
async fn groups_over_http_refuse_multi_partition_topics() {
    let server = common::picomq_server().await;
    let base = server.base_url.clone();
    let client = Client::new();
    create(&client, &base, "/single").await;
    let spread = server
        .node
        .topics()
        .create(CreateCommand {
            partitions: 2,
            ..CreateCommand::new("/spread", "text/plain")
        })
        .await
        .unwrap()
        .meta
        .topic;

    let (status, _) = join(
        &client,
        &base,
        "readers",
        json!({ "subscription": ["/spread"] }),
    )
    .await;
    assert_eq!(status, 400);

    let commit = client
        .put(format!("{base}/_groups/readers/offsets"))
        .json(&json!({ "offsets": { "/spread": { "position": 1 } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(commit.status(), 400);

    let fetch = client
        .get(format!("{base}/_groups/readers/offsets?stream=/spread"))
        .send()
        .await
        .unwrap();
    assert_eq!(fetch.status(), 400);

    let commit = client
        .put(format!("{base}/_groups/readers/offsets"))
        .json(&json!({ "offsets": { "/single": { "position": 4 } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(commit.status(), 204);
    server
        .node
        .groups()
        .commit_offsets(
            None,
            "readers",
            None,
            &[0, 1].map(|index| OffsetCommit {
                partition: Partition::new(spread.id, index),
                value: CommittedOffset {
                    position: 9,
                    leader_epoch: None,
                    metadata: None,
                },
            }),
        )
        .await
        .unwrap();

    let all: Value = client
        .get(format!("{base}/_groups/readers/offsets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        all["offsets"],
        json!({ "/single": { "position": 4, "metadata": null } })
    );
}

#[tokio::test]
async fn groups_are_deleted_only_when_empty() {
    let server = common::picomq_server().await;
    let base = server.base_url.clone();
    let client = Client::new();
    create(&client, &base, "/jobs").await;
    let remove = || client.delete(format!("{base}/_groups/workers")).send();

    assert_eq!(remove().await.unwrap().status(), 404);

    let (status, joined) = join(
        &client,
        &base,
        "workers",
        json!({ "clientId": "w1", "subscription": ["/jobs"] }),
    )
    .await;
    assert_eq!(status, 200, "{joined}");
    let member = joined["memberId"].as_str().unwrap();

    assert_eq!(remove().await.unwrap().status(), 409);

    let left = client
        .delete(format!("{base}/_groups/workers/members/{member}"))
        .send()
        .await
        .unwrap();
    assert_eq!(left.status(), 204);

    assert_eq!(remove().await.unwrap().status(), 204);
    let described = client
        .get(format!("{base}/_groups/workers"))
        .send()
        .await
        .unwrap();
    assert_eq!(described.status(), 404);
}

#[tokio::test]
async fn both_spellings_of_a_stream_are_one_subscription() {
    let server = common::picomq_server().await;
    let base = server.base_url.clone();
    let client = Client::new();
    create(&client, &base, "/s/a").await;

    let (status, joined) = join(
        &client,
        &base,
        "spellings",
        json!({ "subscription": ["/s/a", "/s.a"] }),
    )
    .await;

    assert_eq!(status, 200, "{joined}");
    assert_eq!(sorted(&joined["assignment"]), ["/s/a"]);
}
