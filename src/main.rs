use futures::stream::{self, StreamExt};
use reqwest::Client;
use scraper::{Html, Selector};
use std::fs;
use std::path::Path;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use url::Url;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new();
    let base_url = "https://scriptslug.com";

    // Read links from file
    let links_content = fs::read_to_string("links.txt")?;
    let links: Vec<String> = links_content
        .lines()
        .map(|line| line.trim().trim_matches('"').to_string())
        .filter(|line| !line.is_empty())
        .collect();

    println!("Found {} links to process", links.len());

    // Create downloads directory
    fs::create_dir_all("downloads")?;

    // Process links in parallel (limit concurrent requests)
    let concurrent_limit = 5;

    stream::iter(links)
        .map(|link| {
            let client = client.clone();
            let base_url = base_url.to_string();
            async move { process_script_page(&client, &base_url, &link).await }
        })
        .buffer_unordered(concurrent_limit)
        .for_each(|result| async move {
            match result {
                Ok(filename) => println!("✓ Downloaded: {}", filename),
                Err(e) => eprintln!("✗ Error: {}", e),
            }
        })
        .await;

    println!("All downloads completed!");
    Ok(())
}

async fn process_script_page(
    client: &Client,
    base_url: &str,
    script_path: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let page_url = format!("{}{}", base_url, script_path);

    // Fetch the script page
    let response = client.get(&page_url).send().await?;
    let html_content = response.text().await?;

    // Parse HTML and find PDF link
    let document = Html::parse_document(&html_content);
    let pdf_link = extract_pdf_link(&document)?;

    // Download the PDF
    let filename = download_pdf(client, &pdf_link, script_path).await?;

    Ok(filename)
}

fn extract_pdf_link(document: &Html) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    // Try multiple selectors to find the PDF link
    let selectors = [
        "a.js-button-read",
        "a[title*='Script PDF Download']",
        "a[href*='.pdf']",
        "a:contains('Read the Script')",
    ];

    for selector_str in &selectors {
        if let Ok(selector) = Selector::parse(selector_str) {
            for element in document.select(&selector) {
                if let Some(href) = element.value().attr("href") {
                    if href.contains(".pdf") {
                        return Ok(href.to_string());
                    }
                }
            }
        }
    }

    // Fallback: look for any PDF link
    let pdf_selector = Selector::parse("a[href*='.']").unwrap();
    for element in document.select(&pdf_selector) {
        if let Some(href) = element.value().attr("href") {
            return Ok(href.to_string());
        }
    }

    Err(format!("PDF link not found{:?}", document).into())
}

async fn download_pdf(
    client: &Client,
    pdf_url: &str,
    script_path: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    // Generate filename from script path
    let script_name = script_path
        .trim_start_matches("/script/")
        .replace("/", "-")
        .replace(" ", "-");

    let filename = format!("downloads/{}.pdf", script_name);

    // Skip if file already exists
    if Path::new(&filename).exists() {
        return Ok(format!("{} (already exists)", filename));
    }

    // Download PDF
    let response = client.get(pdf_url).send().await?;

    if !response.status().is_success() {
        return Err(format!("Failed to download PDF: HTTP {}", response.status()).into());
    }

    let content = response.bytes().await?;

    // Save to file
    let mut file = File::create(&filename).await?;
    file.write_all(&content).await?;

    Ok(filename)
}
