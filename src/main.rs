use anyhow::{Context, Result};
use chrono::Utc;
use google_sheets4::{
    Sheets,
    api::ValueRange,
    hyper, hyper_rustls,
    oauth2::{self, InstalledFlowAuthenticator, InstalledFlowReturnMethod},
};
use lazy_static::lazy_static;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::json;
use std::error::Error;
use std::fs;
use std::sync::{Arc, Mutex};
use std::{collections::HashMap, time::Duration};
use tokio::time::sleep;

// ---------------- CONFIG ----------------
const VALIDATOR_ID: &str = "mineL1YNwcRnxN93B2sX6q22R11WfRqxnY4NBV8KfFY";
const SOLANA_RPC_URL: &str = "https://api.mainnet-beta.solana.com";
const LOOP_INTERVAL_SECS: u64 = 1500;
const OUTPUT_DIR: &str = "data_results";
const SPREADSHEET_ID: &str = "1Qu7rRxctgysMEsMqpbioxxvSCDBZFjIMWMHr8e83IDI";
const RANGE: &str = "Sheet1!A1";
// ---------------------------------------

// ---------------- GLOBAL CACHE ----------------
lazy_static! {
    static ref LAST_SEEN_SLOT: Arc<Mutex<u64>> = Arc::new(Mutex::new(0));
}

// optional: persist cache between runs
const CACHE_FILE: &str = "last_slot.cache";
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.00;
const PADDING: u64 = 20;

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
struct TrilliumValidatorInfo {
    activated_stake: Option<f64>,
    client_type: Option<String>,
    is_dz: Option<bool>,
    authorized_voter: Option<String>,
    vote_account_pubkey: Option<String>,
    asn_org: Option<String>,
    continent: Option<String>,
    country: Option<String>,
    city: Option<String>,
    website: Option<String>,
    name: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
struct MetricsInfo {
    id: Option<String>,
    slot: Option<u64>,
    block_rewards_sol: Option<f64>,
    tip_rewards_sol: Option<f64>,
    is_leader: Option<bool>,
    trillium_validator_info: Option<TrilliumValidatorInfo>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let client = Client::new();
    fs::create_dir_all(OUTPUT_DIR).context("failed to create output dir")?;

    loop {
        if let Err(e) = run_cycle(&client).await {
            eprintln!("Cycle error: {:?}", e);
        }
        sleep(Duration::from_secs(LOOP_INTERVAL_SECS)).await;
    }
}

fn trim_old_slots(leader_slots: &mut Vec<u64>, current_slot: u64) {
    let lower_bound = current_slot.saturating_sub(1500);
    leader_slots.retain(|&slot| slot <= lower_bound);
}

async fn run_cycle(client: &Client) -> Result<()> {
    // Fetch leader schedule
    let (mut new_slots, current_slot) = fetch_new_leader_slots(&client).await?;
    if new_slots.is_empty() {
        return Ok(()); // nothing to do
    }

    trim_old_slots(&mut new_slots, current_slot);

    let sequences = extract_consecutive_sets(new_slots);
    let expanded_sequences = expand_ranges(sequences, PADDING);

    // TODO remove this
    // let expanded_sequences = vec![expanded_sequences.first().unwrap().clone()];
    // println!(
    //     "expanded seq {:?}",
    //     expanded_sequences.last().unwrap().clone()
    // );

    let mut results: HashMap<u64, MetricsInfo> = HashMap::new();

    process_expanded_sequences(&expanded_sequences, &mut results).await;
    // println!("results seq {:?}", results);

    // 1️⃣ Initialize Google Sheets hub
    let hub = get_sheets_hub("client_secret_1032928663145-o5jr2s4l35m6uvsgdhea9tt5vb3e94d7.apps.googleusercontent.com.json").await;

    if let Ok(hub) = hub {
        let mut sorted: Vec<_> = results.iter().collect();
        sorted.sort_by_key(|(slot, _)| **slot);
        for (slot, info) in sorted.iter() {
            if let Some(trillium_info) =
                fetch_trillium_info(&client, &info.id.clone().unwrap_or(String::default())).await?
            {
                let mut our_bk = 0.0;
                let mut bk = 0.0;
                let mut our_tip = 0.0;
                let mut tip = 0.0;

                if info.is_leader.unwrap_or(false) {
                    our_bk = info.block_rewards_sol.unwrap_or(0.0);
                    our_tip = info.tip_rewards_sol.unwrap_or(0.0);
                } else {
                    bk = info.block_rewards_sol.unwrap_or(0.0);
                    tip = info.tip_rewards_sol.unwrap_or(0.0);
                }
                let row = vec![
                    json!(Utc::now().format("%Y-%m-%dT%H:%M:%S").to_string()), // string
                    json!(slot),                                               // number
                    json!(bk),                                                 // number
                    json!(our_bk),
                    json!(tip), // number
                    json!(our_tip),
                    json!(info.is_leader.unwrap_or(false)), // boolean
                    json!(trillium_info.activated_stake.unwrap_or(0.0)),
                    json!(trillium_info.client_type.unwrap_or(String::default())),
                    json!(trillium_info.is_dz.unwrap_or(false)),
                    json!(trillium_info.asn_org.unwrap_or(String::default())),
                    json!(trillium_info.continent.unwrap_or(String::default())),
                    json!(trillium_info.country.unwrap_or(String::default())),
                    json!(trillium_info.city.unwrap_or(String::default())),
                    json!(trillium_info.name.unwrap_or(String::default())),
                    json!(trillium_info.website.unwrap_or(String::default())),
                    json!(info.id.clone().unwrap_or(String::default())),
                    json!(
                        trillium_info
                            .vote_account_pubkey
                            .unwrap_or(String::default())
                    ),
                ];
                // println!("row {:?}", row);
                // 2️⃣ Append a normal row
                let _ = append_row(&hub, row).await;
                // append_empty_row(&hub).await;
                // sleep(Duration::from_millis(1000)).await;
            } else {
                println!("No data returned for this validator.");
            }
        }

        for _ in 0..5 {
            let row = vec![
                json!(Utc::now().format("%Y-%m-%dT%H:%M:%S").to_string()), // string
                json!(0),                                                  // number
                json!(0.0),                                                // number
                json!(0.0),
                json!(0.0), // number
                json!(0.0),
                json!(false), // boolean
            ];
            // println!("row {:?}", row);
            // 2️⃣ Append a normal row
            let _ = append_row(&hub, row).await;
        }
    }

    // // 3️⃣ Append an empty row
    // append_empty_row(&hub).await?;

    // for slot in new_slots {
    //     // 3Compute ±20 range
    //     let slot = slot as u64;
    //     let mut slots: Vec<u64> = Vec::new();
    //     for s in (slot - SLOT_RANGE)..=(slot + SLOT_RANGE) {
    //         if s > 0 {
    //             slots.push(s);
    //         }
    //     }

    //     // Create timestamp folder
    //     let ts = Utc::now().format("%Y%m%d_%H%M%S").to_string();
    //     let folder = PathBuf::from(OUTPUT_DIR).join(ts);
    //     fs::create_dir_all(&folder)?;

    //     let request_body = serde_json::json!({
    //         "jsonrpc": "2.0",
    //         "id": 1,
    //         "method": "getSlotLeaders",
    //         "params": [slots.first().unwrap(), slots.len()]
    //     });

    //     let response = client
    //         .post(SOLANA_RPC_URL)
    //         .json(&request_body)
    //         .send()
    //         .await?
    //         .json::<Value>()
    //         .await?;

    //     if let Some(leaders) = response["result"].as_array() {
    //         let leaders: Vec<String> = leaders
    //             .iter()
    //             .filter_map(|val| val.as_str().map(|s| s.to_string()))
    //             .collect();

    //         let slot_leader_map: HashMap<u64, String> =
    //             slots.into_iter().zip(leaders.into_iter()).collect();

    //         // For each slot: call Trillium & Solana RPC
    //         for (slot, id) in slot_leader_map.into_iter() {
    //             // https://solanacompass.com/blocks/query?sort=&page=1&per_page=44&filter[slots]=376351928,376351932

    //             if let Some(info) = fetch_trillium_info(&client, &id).await? {
    //                 println!("✅ Trillium Validator Info:");
    //                 println!("{:#?}", info);
    //                 results.insert(slot, info);
    //             } else {
    //                 println!("No data returned for this validator.");
    //             }
    //         }
    //     }

    //     println!("results {:?}", results)
    // }

    Ok(())
}

fn load_last_seen_slot() -> u64 {
    fs::read_to_string(CACHE_FILE)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn save_last_seen_slot(slot: u64) {
    let _ = fs::write(CACHE_FILE, slot.to_string());
}

// ---------------- FETCH LOGIC ----------------
async fn fetch_new_leader_slots(client: &reqwest::Client) -> Result<(Vec<u64>, u64)> {
    let (all_slots, current_slot) = get_leader_slots(SOLANA_RPC_URL, VALIDATOR_ID, client).await?;
    // println!("Leader slots for {}: {:?}", VALIDATOR_ID, slots);

    if all_slots.is_empty() {
        println!("No leader slots found for validator.");
        return Ok((vec![], 0));
    }

    // Load cached last seen slot
    let mut cache = LAST_SEEN_SLOT.lock().unwrap();
    if *cache == 0 {
        *cache = load_last_seen_slot();
    }

    // Filter only new slots
    let new_slots: Vec<u64> = all_slots.iter().cloned().filter(|s| *s > *cache).collect();

    if new_slots.is_empty() {
        println!(
            "No new leader slots since last check (last seen {}).",
            *cache
        );
        return Ok((vec![], 0));
    }

    let latest = *new_slots.iter().max().unwrap_or(&cache);
    println!(
        "Found {} new leader slots. Last new slot: {}",
        new_slots.len(),
        latest,
    );

    // Update cache
    *cache = latest;
    save_last_seen_slot(latest);

    Ok((new_slots, current_slot))
}

async fn fetch_trillium_info(
    client: &reqwest::Client,
    id: &str,
) -> anyhow::Result<Option<TrilliumValidatorInfo>> {
    let url = format!("https://api.trillium.so/validator_rewards/{id}");
    let resp: Value = client
        .get(&url)
        .send()
        .await?
        .json()
        .await
        .unwrap_or(Value::Null);

    // If it's an array, take the first element
    let first = resp.as_array().and_then(|arr| arr.first()).cloned();

    // Deserialize only if we have valid JSON
    if let Some(val) = first {
        let parsed: TrilliumValidatorInfo = serde_json::from_value(val)?;
        Ok(Some(parsed))
    } else {
        Ok(None)
    }
}

pub async fn fetch_block_rewards(slots: &[u64]) -> Result<HashMap<u64, (u64, u64, String)>> {
    let base = "https://solanacompass.com/blocks/query";
    let slots_param = slots
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>()
        .join(",");

    let per_page = PADDING * 2 + 4;
    let page = 1;

    let url = format!(
        "{}?sort=&page={}&per_page={}&filter[slots]={}",
        base, page, per_page, slots_param
    );

    println!("url {}", url);

    let client = Client::new();
    let resp: Value = client
        .get(&url)
        .send()
        .await
        .context("Failed to send request")?
        .json()
        .await
        .context("Failed to parse JSON response")?;

    let mut map = HashMap::new();

    if let Some(blocks) = resp["data"].as_array() {
        for block in blocks {
            let slot = block["slot"].as_u64().unwrap_or_default();
            let rewards = block["rewards"].as_u64().unwrap_or_default();
            let jito_total = block["fees"]["jito_total"].as_u64().unwrap_or_default();
            let id = String::from(block["leader_leader"].as_str().unwrap_or_default());
            map.insert(slot, (rewards, jito_total, id));
        }
    }

    Ok(map)
}

/// Returns the absolute leader slots for a validator identity.
pub async fn get_leader_slots(
    rpc_url: &str,
    validator_identity: &str,
    client: &reqwest::Client,
) -> Result<(Vec<u64>, u64)> {
    // Step 1️⃣: Get epoch info (to compute absolute slots)
    let epoch_info_req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getEpochInfo"
    });
    let epoch_info: Value = client
        .post(rpc_url)
        .json(&epoch_info_req)
        .send()
        .await?
        .json()
        .await
        .context("failed to fetch epoch info")?;

    let epoch_start_slot = epoch_info["result"]["absoluteSlot"].as_u64().unwrap_or(0)
        - epoch_info["result"]["slotIndex"].as_u64().unwrap_or(0);

    // Step 2️⃣: Get leader schedule for current epoch
    let leader_req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getLeaderSchedule",
        "params": [null] // null = current epoch
    });

    let leader_resp: Value = client
        .post(rpc_url)
        .json(&leader_req)
        .send()
        .await?
        .json()
        .await
        .context("failed to parse leader schedule json")?;

    // Step 3️⃣: Extract slots for the validator
    let Some(slots_array) = leader_resp["result"][validator_identity].as_array() else {
        println!("Validator not found in leader schedule.");
        return Ok((vec![], 0));
    };

    let relative_slots: Vec<u64> = slots_array.iter().filter_map(|s| s.as_u64()).collect();

    // Step 4️⃣: Convert to absolute slots
    let absolute_slots: Vec<u64> = relative_slots
        .iter()
        .map(|s| epoch_start_slot + s)
        .collect();

    let current_slot = epoch_info["result"]["absoluteSlot"].as_u64().unwrap_or(0);
    Ok((absolute_slots, current_slot))
}

fn extract_consecutive_sets(nums: Vec<u64>) -> Vec<Vec<u64>> {
    let mut result = Vec::new();
    let mut current = Vec::new();

    for &n in &nums {
        if current.is_empty() {
            current.push(n);
        } else if n == current.last().unwrap() + 1 {
            current.push(n);
        } else {
            // sequence broke
            if current.len() >= 4 {
                result.push(current.clone());
            }
            current.clear();
            current.push(n);
        }
    }

    // handle last sequence
    if current.len() >= 4 {
        result.push(current);
    }

    result
}

fn expand_ranges(input: Vec<Vec<u64>>, padding: u64) -> Vec<Vec<(u64, bool)>> {
    let mut expanded = Vec::new();

    for range in input {
        if range.is_empty() {
            continue;
        }

        let start = range.first().unwrap() - padding;
        let end = range.last().unwrap() + padding;

        let mut expanded_range = Vec::new();
        for slot in start..=end {
            if range.contains(&slot) {
                expanded_range.push((slot, true))
            } else {
                expanded_range.push((slot, false))
            }
        }
        expanded.push(expanded_range);
    }

    expanded
}

/// Processes expanded slot sequences, fetches rewards, and builds metrics.
async fn process_expanded_sequences(
    expanded_sequences: &Vec<Vec<(u64, bool)>>,
    results: &mut HashMap<u64, MetricsInfo>,
) {
    for expanded_sequence in expanded_sequences {
        if expanded_sequence.is_empty() {
            continue;
        }

        // Extract the slot range for rewards fetch
        let start = expanded_sequence.first().unwrap().0;
        let end = expanded_sequence.last().unwrap().0;
        let slots_range = vec![start, end];

        if let Ok(rewards) = fetch_block_rewards(&slots_range).await {
            // Build a quick lookup table for is_leader flag
            let leader_map: HashMap<u64, bool> =
                expanded_sequence.iter().cloned().collect::<HashMap<_, _>>();

            for (slot, (block_rewards, tips, id)) in rewards {
                if let Some(is_leader) = leader_map.get(&slot) {
                    let mut metrics_info = MetricsInfo::default();
                    metrics_info.block_rewards_sol = Some(block_rewards as f64 / LAMPORTS_PER_SOL);
                    metrics_info.tip_rewards_sol = Some(tips as f64 / LAMPORTS_PER_SOL);
                    metrics_info.is_leader = Some(*is_leader);
                    metrics_info.id = Some(id);

                    results.insert(slot, metrics_info);
                }
            }
        }
    }
}

/// Initializes Google Sheets API client
async fn get_sheets_hub(
    secret_path: &str,
) -> Result<Sheets<hyper_rustls::HttpsConnector<hyper::client::HttpConnector>>, Box<dyn Error>> {
    let secret = oauth2::read_application_secret(secret_path).await?;

    let auth = InstalledFlowAuthenticator::builder(secret, InstalledFlowReturnMethod::HTTPRedirect)
        .persist_tokens_to_disk("token.json")
        .build()
        .await?;

    let https = hyper_rustls::HttpsConnectorBuilder::new()
        .with_native_roots()
        .expect("Failed to load native roots")
        .https_or_http()
        .enable_http1()
        .build();

    let client = hyper::Client::builder().build(https);
    Ok(Sheets::new(client, auth))
}

/// Appends a given row to the Google Sheet
async fn append_row(
    hub: &Sheets<hyper_rustls::HttpsConnector<hyper::client::HttpConnector>>,
    row_data: Vec<serde_json::Value>,
) -> Result<(), Box<dyn Error>> {
    let new_row = vec![row_data.into_iter().map(|v| json!(v)).collect::<Vec<_>>()];

    let value_range = ValueRange {
        values: Some(new_row),
        ..Default::default()
    };

    let _ = hub
        .spreadsheets()
        .values_append(value_range, SPREADSHEET_ID, RANGE)
        .value_input_option("RAW")
        .insert_data_option("INSERT_ROWS")
        .doit()
        .await?;

    // println!("Row appended: {:?}", result.1);
    Ok(())
}
