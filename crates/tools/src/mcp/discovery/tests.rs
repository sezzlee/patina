mod retrieval;
use super::*;

fn remote(server: &str, name: &str, description: &str, schema: &Value) -> Definition {
    DiscoveredTool {
        description: description.into(),
        input_schema: schema.as_object().unwrap().clone(),
        output_schema: None,
        read_only: true,
    }
    .deferred(
        crate::mcp::model_names(server, [name])
            .unwrap()
            .remove(name)
            .unwrap(),
        false,
        ApplicationId(Uuid::nil()),
        Source::External {
            id: Uuid::nil(),
            url: "https://fixture.example".into(),
            connection: None,
            generation: Some(1),
        },
        server,
        name,
    )
    .unwrap()
}

#[test]
fn user_catalog_cursor_rejects_another_session_or_a_nonmatching_revocation() {
    let page = |scope: CatalogScope, extra: bool, input: Value| {
        let mut tools = vec![];
        for (index, name) in ["get_a", "get_b", "remove"]
            .iter()
            .take(if extra { 3 } else { 2 })
            .enumerate()
        {
            let reference = format!("{index:064x}");
            tools.push(
                DiscoveredTool {
                    description: "sentinel".into(),
                    input_schema: json!({"type":"object"}).as_object().unwrap().clone(),
                    output_schema: None,
                    read_only: true,
                }
                .deferred(
                    format!("mcp_user_{index}"),
                    false,
                    ApplicationId(Uuid::nil()),
                    Source::UserGateway { scope, reference },
                    "records",
                    name,
                )
                .unwrap(),
            );
        }
        let registry = Catalog::new(tools).unwrap();
        search(registry.deferred(), &input, 4096, &BTreeMap::new())
    };
    let session = CatalogScope::Session(patina_contracts::SessionId(Uuid::nil()));
    let first = page(session, true, json!({"query":"get","limit":1})).unwrap();
    let receipt: Value = serde_json::from_str(&first).unwrap();
    let cursor = receipt["next_cursor"].as_str().unwrap();
    assert_eq!(cursor.len(), 66);
    assert!(cursor.ends_with(":1") && !cursor.contains("sentinel"));
    let next = json!({"query":"get","cursor":cursor});
    assert!(page(session, true, next.clone()).unwrap().contains("get_b"));
    assert!(page(CatalogScope::Workflow(Uuid::nil()), true, next.clone()).is_err());
    assert!(page(session, false, next.clone()).is_err());
    assert!(
        page(
            CatalogScope::Session(patina_contracts::SessionId(Uuid::now_v7())),
            true,
            next
        )
        .is_err()
    );
    let miss: Value =
        serde_json::from_str(&page(session, true, json!({"query":"absent"})).unwrap()).unwrap();
    assert_eq!(
        miss,
        json!({"tools":[],"next_cursor":null,"note":"No matches. An empty query browses."})
    );
}

fn tool(server: &str, name: &str) -> Definition {
    remote(
        server,
        name,
        "Private record lookup",
        &json!({"type":"object"}),
    )
}

#[test]
fn provider_declarations_are_independent_of_registry_size() {
    let empty = Catalog::new([]).unwrap().with_discovery(false).unwrap();
    assert!(empty.provider_tools().is_empty());
    let fixed = empty.with_discovery(true).unwrap();
    let bytes = serde_json::to_vec(&fixed.provider_tools()).unwrap();
    assert_eq!(fixed.provider_tools().len(), 2);
    assert!(matches!(
        fixed.with_discovery(true),
        Err(CatalogError::Duplicate)
    ));
    for count in [1, 256] {
        let registry =
            Catalog::new((0..count).map(|index| tool("records", &format!("find_{index}"))))
                .unwrap()
                .with_discovery(true)
                .unwrap();
        assert_eq!(registry.deferred().count(), count);
        assert_eq!(
            serde_json::to_vec(&registry.provider_tools()).unwrap(),
            bytes
        );
    }
}

fn names(catalog: &Catalog, query: &str) -> Vec<String> {
    let page: Value = serde_json::from_str(
        &search(
            catalog.deferred(),
            &json!({"query":query}),
            MODEL_BYTES,
            &BTreeMap::new(),
        )
        .unwrap(),
    )
    .unwrap();
    page["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["name"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn search_ranks_partial_matches_in_any_word_order() {
    let catalog = Catalog::new([
        tool("docs", "listDatabases"),
        tool("docs", "list_files"),
        tool("docs", "create_database"),
    ])
    .unwrap();
    for (query, expected) in [
        ("where are files", vec!["list_files"]),
        (
            "list databases",
            vec!["listDatabases", "list_files", "create_database"],
        ),
        (
            "databases list",
            vec!["listDatabases", "list_files", "create_database"],
        ),
    ] {
        assert_eq!(names(&catalog, query), expected, "{query}");
    }
}

#[test]
fn short_substrings_in_questions_do_not_outweigh_whole_words() {
    let schema = json!({"type":"object"});
    let catalog = Catalog::new([
        remote("hub", "document_index", "lookup", &schema),
        remote("hub", "export", "send", &schema),
    ])
    .unwrap();
    assert_eq!(names(&catalog, "how do I export?"), ["export"]);
}

#[test]
fn exact_spelling_precedes_folded_names_and_partial_matches() {
    let catalog = Catalog::new([
        tool("docs", "resume"),
        tool("docs", "résumé"),
        tool("docs", "isik"),
        tool("docs", "ışık"),
        remote(
            "docs",
            "resume_resume",
            "resume resume",
            &json!({"type":"object"}),
        ),
    ])
    .unwrap();
    for (query, expected) in [
        ("RÉSUMÉ", vec!["résumé", "resume", "resume_resume"]),
        ("resume", vec!["resume", "résumé", "resume_resume"]),
        ("DOCS.Résumé", vec!["résumé", "resume"]),
        ("ışık", vec!["ışık", "isik"]),
    ] {
        assert_eq!(names(&catalog, query), expected, "{query}");
    }
}

#[test]
fn search_folds_accents_and_splits_names_without_losing_substrings() {
    let catalog = Catalog::new([
        tool("arşiv", "İçerik-Kayıt.get/Files"),
        tool("docs", "listItems"),
        tool("docs", "itemstore"),
        tool("docs", "ΟΣ"),
    ])
    .unwrap();
    for (query, expected) in [
        ("ICERIK KAYIT", vec!["İçerik-Kayıt.get/Files"]),
        ("kayit", vec!["İçerik-Kayıt.get/Files"]),
        ("icerik", vec!["İçerik-Kayıt.get/Files"]),
        ("arsiv", vec!["İçerik-Kayıt.get/Files"]),
        ("get files?", vec!["İçerik-Kayıt.get/Files"]),
        ("items", vec!["listItems", "itemstore"]),
        ("stite", vec!["listItems"]),
        ("DOCS.listItems", vec!["listItems"]),
        ("ος", vec!["ΟΣ"]),
    ] {
        assert_eq!(names(&catalog, query), expected, "{query}");
    }
}

#[test]
fn filler_words_do_not_outweigh_the_subject() {
    let schema = json!({"type":"object"});
    let catalog = Catalog::new([
        remote("shop", "list_invoices", "List invoices", &schema),
        remote(
            "shop",
            "send_message",
            "Send a message to the team for this project",
            &schema,
        ),
        remote(
            "shop",
            "set_status",
            "Set what the team is doing for this week",
            &schema,
        ),
        remote("shop", "read_page", "Read the page", &schema),
    ])
    .unwrap();
    assert_eq!(
        names(&catalog, "what are the invoices for this month")[0],
        "list_invoices"
    );
}

#[test]
fn invoice_question_keeps_its_subject_in_a_larger_catalog() {
    let schema = json!({"type":"object"});
    let tools = [
        ("list_invoices", "List invoices"),
        (
            "send_message",
            "Send a message to the team for this project",
        ),
        ("set_status", "Set what the team is doing for this week"),
        ("read_page", "Read the page"),
        ("get_calendar", "Show events for this month"),
        ("get_balance", "Current account balance"),
        ("record_payment", "Record a payment"),
        ("create_refund", "Refund a charge"),
        ("list_customers", "Find customers by region"),
        ("update_customer", "Update contact details"),
        ("list_orders", "Show orders for a customer"),
        ("place_order", "Create an order"),
        ("cancel_order", "Cancel a pending order"),
        ("track_delivery", "Find the latest shipment location"),
        ("check_stock", "Check which items are in stock"),
        ("set_price", "Change the price of an item"),
        ("find_product", "Find products by keyword"),
        ("upload_file", "Store a file"),
        ("download_file", "Download a document"),
        ("list_folders", "List folders in this workspace"),
        ("create_page", "Create a blank page"),
        ("find_messages", "Search the message archive"),
        ("add_member", "Invite someone to the team"),
        ("list_members", "List active members"),
        ("assign_task", "Assign this task to a member"),
        ("close_task", "Complete a task"),
        ("export_report", "Export the current report"),
        ("get_alerts", "Show what changed this week"),
        ("set_reminder", "Schedule a reminder"),
        ("list_projects", "List projects for this team"),
    ];
    let catalog =
        Catalog::new(tools.map(|(name, description)| remote("shop", name, description, &schema)))
            .unwrap();
    assert_eq!(
        names(&catalog, "what are the invoices for this month")[0],
        "list_invoices"
    );
}

#[test]
fn subject_matches_add_up_and_function_words_can_stand_alone() {
    let schema = json!({"type":"object"});
    let catalog = Catalog::new([
        remote("shop", "send_invoice", "Send an invoice", &schema),
        remote(
            "shop",
            "send_customer_invoice",
            "Send an invoice to a customer",
            &schema,
        ),
        remote("shop", "get_customer", "Find a customer", &schema),
        remote("shop", "set_status", "Set what the team is doing", &schema),
    ])
    .unwrap();
    for (query, expected) in [
        (
            "send the invoice to the customer",
            vec!["send_customer_invoice", "send_invoice", "get_customer"],
        ),
        ("what is the", vec!["set_status"]),
        (
            "müşteri için invoice gönder",
            vec!["send_invoice", "send_customer_invoice"],
        ),
    ] {
        assert_eq!(names(&catalog, query), expected, "{query}");
    }
}

#[test]
fn a_name_word_beats_three_words_in_a_long_description() {
    let schema = json!({"type":"object"});
    let catalog = Catalog::new([
        remote("shop", "list_invoices", "List documents", &schema),
        remote("shop", "get_summary", "Summarize activity across all departments with optional sections for invoices, payments and refunds from previous reporting periods", &schema),
    ]).unwrap();
    assert_eq!(
        names(&catalog, "invoices payments refunds"),
        ["list_invoices", "get_summary"]
    );
}

#[test]
fn rare_words_outweigh_common_words_and_repetition() {
    let schema = json!({"type":"object"});
    let catalog = Catalog::new([
        remote("docs", "alpha", &"read ".repeat(200), &schema),
        remote("docs", "beta", "read", &schema),
        remote("docs", "gamma", "read", &schema),
        remote("docs", "zeta", "quartz", &schema),
    ])
    .unwrap();
    for (query, expected) in [
        ("read quartz", vec!["zeta", "beta", "gamma", "alpha"]),
        ("read", vec!["beta", "gamma", "alpha"]),
    ] {
        assert_eq!(names(&catalog, query), expected, "{query}");
    }
}

#[test]
fn no_matches_only_samples_visible_names_within_budget() {
    let catalog = Catalog::new([
        tool("docs", "call_tool"),
        tool("docs", "hidden"),
        tool("docs", "read"),
        tool("files", "list"),
    ])
    .unwrap();
    let page = |input: Value, budget| -> Value {
        let visible = catalog.deferred().filter(|(_, t)| t.original != "hidden");
        let text = search(visible, &input, budget, &BTreeMap::new()).unwrap();
        assert!(text.len() <= budget);
        assert!(!text.contains("hidden"));
        serde_json::from_str(&text).unwrap()
    };
    let input = json!({"query":"absent"});
    let full = page(input.clone(), MODEL_BYTES);
    assert_eq!(full["tools"], json!([]));
    assert_eq!(
        full["available_sample"],
        json!({"docs":["call_tool","read"],"files":["list"]})
    );
    assert!(full["note"].as_str().unwrap().contains("No matches"));
    assert!(full["note"].as_str().unwrap().contains("empty query"));
    let filtered = page(json!({"query":"absent","server":"files"}), MODEL_BYTES);
    assert_eq!(filtered["available_sample"], json!({"files":["list"]}));
    let small = page(input.clone(), 120);
    assert_eq!(small["available_sample"], json!({"docs":["call_tool"]}));
    assert_eq!(page(input.clone(), 64)["note"], "No matches.");
    assert_eq!(page(input, 31), json!({"tools":[],"next_cursor":null}));
}

#[test]
fn a_remote_call_tool_has_its_own_server_and_reference() {
    let catalog = Catalog::new([tool("docs", "call_tool")])
        .unwrap()
        .with_discovery(true)
        .unwrap();
    let input = json!({"query":"call_tool"});
    let result: Value = serde_json::from_str(
        &search(catalog.deferred(), &input, MODEL_BYTES, &BTreeMap::new()).unwrap(),
    )
    .unwrap();
    let entry = &result["tools"][0];
    assert_eq!(entry["name"], "call_tool");
    assert_eq!(entry["server"], "docs");
    assert_eq!(
        entry["ref"],
        catalog
            .get("mcp_docs_call_tool")
            .unwrap()
            .remote()
            .unwrap()
            .reference
    );
}

#[test]
fn search_pages_are_ranked_and_bound_to_the_authorized_matches() {
    let catalog = Catalog::new([
        tool("beta", "record"),
        tool("alpha", "record_list"),
        tool("alpha", "create"),
    ])
    .unwrap();
    let first = json!({"query":"RECORD unknown", "limit":1});
    let page = |input: &Value| -> Value {
        serde_json::from_str(
            &search(catalog.deferred(), input, MODEL_BYTES, &BTreeMap::new()).unwrap(),
        )
        .unwrap()
    };
    assert_eq!(
        names(&catalog, "record"),
        ["record", "record_list", "create"]
    );
    let receipt = page(&first);
    assert_eq!(receipt["tools"][0]["name"], "record");
    let next = json!({"query":"record unknown", "cursor":receipt["next_cursor"]});
    let rest = page(&next);
    assert_eq!(rest["tools"][0]["name"], "record_list");
    assert_eq!(rest["tools"][1]["name"], "create");
    assert!(rest["next_cursor"].is_null());
    assert_eq!(page(&json!({"server":"beta"}))["tools"], receipt["tools"]);
    assert_eq!(
        page(&json!({"query":"beta.record"}))["tools"],
        receipt["tools"]
    );
    assert_eq!(
        page(&json!({"query":"mcp_beta_record"}))["tools"],
        json!([])
    );
    assert!(
        search(
            catalog.deferred().skip(1),
            &next,
            MODEL_BYTES,
            &BTreeMap::new()
        )
        .is_err()
    );
    assert!(
        search(
            catalog.deferred(),
            &json!({"cursor":"forged"}),
            MODEL_BYTES,
            &BTreeMap::new()
        )
        .is_err()
    );
    assert_eq!(page(&json!({"query":"missing"}))["tools"], json!([]));
}

#[test]
fn unavailable_servers_page_after_matches_and_respect_the_server_filter() {
    let catalog = Catalog::new([tool("live", "search")]).unwrap();
    let missing = BTreeMap::from([("offline".into(), "timeout")]);
    let page = |input: Value| -> Value {
        let text = search(catalog.deferred(), &input, MODEL_BYTES, &missing).unwrap();
        serde_json::from_str(&text).unwrap()
    };
    let first = page(json!({"limit":1}));
    assert_eq!(first["tools"][0]["server"], "live");
    let next = json!({"cursor":first["next_cursor"]});
    let last = page(next.clone());
    assert_eq!(
        last["tools"],
        json!([{"server":"offline","error":"unavailable","reason":"timeout"}])
    );
    assert!(last["next_cursor"].is_null());
    let empty = page(json!({"query":"absent"}));
    assert_eq!(empty["tools"], last["tools"]);
    assert_eq!(empty["available_sample"], json!({"live":["search"]}));
    assert_eq!(page(json!({"server":"live"}))["tools"], first["tools"]);
    assert!(search(catalog.deferred(), &next, MODEL_BYTES, &BTreeMap::new()).is_err());
}

#[test]
fn schema_changes_invalidate_references_and_oversized_entries_are_explicit() {
    let schema = json!({"type":"object","properties":{"key":{"type":"string","description":"é".repeat(700)}}});
    let catalog = Catalog::new([
        remote("docs", "get", "Private record lookup", &schema),
        tool("docs", "next"),
    ])
    .unwrap();
    let full: Value = serde_json::from_str(
        &search(
            catalog.deferred(),
            &json!({}),
            MODEL_BYTES,
            &BTreeMap::new(),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(full["tools"][0]["inputSchema"], schema);
    assert_ne!(
        full["tools"][0]["ref"],
        tool("docs", "get").remote().unwrap().reference
    );
    let small = search(
        catalog.deferred(),
        &json!({"limit":1}),
        256,
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(small.len() <= 256);
    let receipt: Value = serde_json::from_str(&small).unwrap();
    assert_eq!(receipt["tools"][0]["error"], "definition_too_large");
    assert!(receipt["tools"][0].get("inputSchema").is_none());
    assert!(receipt["next_cursor"].is_string());
}
