use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use db::{AssetFileQueries, AssetFileUpsert, DatabaseConfig, DatabaseManager};
use dotenvy::dotenv;
use serde::Serialize;
use std::env;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use storage::S3Service;
use zip::ZipArchive;

const ASSET_FILE_CACHE_CONTROL: &str = "public, max-age=31536000";
const S3_ASSET_PREFIX: &str = "assets";

#[derive(Debug)]
struct ImportArgs {
    asset_type: String,
    source: PathBuf,
}

#[derive(Debug)]
struct PreparedAssetFile {
    relative_path: String,
    size_bytes: i64,
    content_type: String,
    bytes: Vec<u8>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ImportSummary {
    asset_type: String,
    uploaded_count: usize,
    inactive_count: u64,
    failures: usize,
    completed_at: DateTime<Utc>,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let args = parse_args(env::args().skip(1))?;

    let database_url = database_url_from_env()?;
    let db_manager = DatabaseManager::new(DatabaseConfig::single_db(database_url)).await?;
    let asset_queries = AssetFileQueries::new(db_manager);

    let assets_bucket = env::var("AWS_ASSETS_BUCKET")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let bucket = assets_bucket
        .as_ref()
        .cloned()
        .or_else(|| {
            env::var("AWS_S3_BUCKET")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        })
        .unwrap_or_else(|| "streamfun-assets".to_string());
    let cloudfront_domain = if assets_bucket.is_some() {
        env::var("AWS_ASSETS_CLOUDFRONT_DOMAIN")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    } else {
        env::var("AWS_ASSETS_CLOUDFRONT_DOMAIN")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                env::var("AWS_CLOUDFRONT_DOMAIN")
                    .ok()
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty())
            })
    };
    let s3_service = S3Service::new(bucket.clone(), cloudfront_domain.clone()).await?;

    let files = load_asset_files_from_zip_path(&args.source, &args.asset_type)?;
    if files.is_empty() {
        return Err(anyhow!(
            "No '{}' assets found in zip {}",
            args.asset_type,
            args.source.display()
        ));
    }

    let mut upserts = Vec::with_capacity(files.len());
    for file in files {
        let s3_key = format!(
            "{}/{}/{}",
            S3_ASSET_PREFIX, args.asset_type, file.relative_path
        );

        s3_service
            .upload_object(
                &s3_key,
                file.bytes,
                Some(&file.content_type),
                Some(ASSET_FILE_CACHE_CONTROL),
            )
            .await?;

        upserts.push(AssetFileUpsert {
            relative_path: file.relative_path,
            s3_key: s3_key.clone(),
            cdn_url: build_public_url(&bucket, cloudfront_domain.as_deref(), &s3_key),
            content_type: file.content_type,
            size_bytes: file.size_bytes,
        });
    }

    asset_queries
        .upsert_many(&args.asset_type, &upserts)
        .await?;
    let keep_paths: Vec<String> = upserts
        .iter()
        .map(|item| item.relative_path.clone())
        .collect();
    let inactive_count = asset_queries
        .mark_inactive_missing(&args.asset_type, &keep_paths)
        .await?;

    let summary = ImportSummary {
        asset_type: args.asset_type,
        uploaded_count: upserts.len(),
        inactive_count,
        failures: 0,
        completed_at: Utc::now(),
    };
    println!("{}", serde_json::to_string_pretty(&summary)?);

    Ok(())
}

fn parse_args<I>(mut args: I) -> Result<ImportArgs>
where
    I: Iterator<Item = String>,
{
    let mut asset_type: Option<String> = None;
    let mut source: Option<PathBuf> = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--asset-type" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("Missing value for --asset-type"))?;
                asset_type = Some(value);
            }
            "--source" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("Missing value for --source"))?;
                source = Some(PathBuf::from(value));
            }
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            other => {
                return Err(anyhow!("Unknown argument: {other}"));
            }
        }
    }

    let asset_type = asset_type.ok_or_else(|| anyhow!("--asset-type is required"))?;
    let source = source.ok_or_else(|| anyhow!("--source is required"))?;

    Ok(ImportArgs { asset_type, source })
}

fn print_usage() {
    eprintln!("Usage:");
    eprintln!(
        "  cargo run -p api --bin assets_import -- --asset-type gifts --source docs/gifts.zip"
    );
}

fn database_url_from_env() -> Result<String> {
    env::var("DATABASE_WRITE_URL")
        .or_else(|_| env::var("DATABASE_URL"))
        .map_err(|_| anyhow!("DATABASE_WRITE_URL or DATABASE_URL must be set"))
}

fn build_public_url(bucket: &str, cloudfront_domain: Option<&str>, s3_key: &str) -> String {
    if let Some(domain) = cloudfront_domain {
        format!("https://{domain}/{s3_key}")
    } else {
        format!("https://{bucket}.s3.amazonaws.com/{s3_key}")
    }
}

fn content_type_for_path(path: &str) -> String {
    mime_guess::from_path(path)
        .first_or_octet_stream()
        .essence_str()
        .to_string()
}

fn should_skip_zip_entry(entry_path: &str, is_dir: bool) -> bool {
    if is_dir {
        return true;
    }

    let normalized = entry_path.replace('\\', "/");
    if normalized.starts_with("__MACOSX/")
        || normalized.contains("/__MACOSX/")
        || normalized.ends_with(".DS_Store")
    {
        return true;
    }

    normalized
        .rsplit('/')
        .next()
        .map(|name| name.starts_with("._"))
        .unwrap_or(false)
}

fn normalize_zip_entry_path(entry_path: &str, asset_type: &str, is_dir: bool) -> Option<String> {
    let normalized = entry_path.replace('\\', "/");
    let normalized = normalized.trim_start_matches("./");

    if should_skip_zip_entry(normalized, is_dir) {
        return None;
    }

    let expected_prefix = format!("{asset_type}/");
    if !normalized.starts_with(&expected_prefix) {
        return None;
    }

    let relative_path = &normalized[expected_prefix.len()..];
    if relative_path.is_empty() {
        return None;
    }

    if relative_path
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return None;
    }

    Some(relative_path.to_string())
}

fn load_asset_files_from_zip_path(
    zip_path: &Path,
    asset_type: &str,
) -> Result<Vec<PreparedAssetFile>> {
    let file = File::open(zip_path)?;
    let mut archive = ZipArchive::new(file)?;

    let mut files = Vec::new();
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let entry_name = entry.name().to_string();

        let Some(relative_path) = normalize_zip_entry_path(&entry_name, asset_type, entry.is_dir())
        else {
            continue;
        };

        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes)?;

        files.push(PreparedAssetFile {
            relative_path: relative_path.clone(),
            size_bytes: bytes.len() as i64,
            content_type: content_type_for_path(&relative_path),
            bytes,
        });
    }

    files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use uuid::Uuid;
    use zip::write::FileOptions;
    use zip::ZipWriter;

    #[test]
    fn normalize_zip_entry_path_skips_junk_and_normalizes_path() {
        assert_eq!(
            normalize_zip_entry_path("gifts/lottie/Star Badge.json", "gifts", false),
            Some("lottie/Star Badge.json".to_string())
        );
        assert_eq!(
            normalize_zip_entry_path("__MACOSX/gifts/._Star Badge.json", "gifts", false),
            None
        );
        assert_eq!(
            normalize_zip_entry_path("gifts/.DS_Store", "gifts", false),
            None
        );
        assert_eq!(
            normalize_zip_entry_path("other/path/file.json", "gifts", false),
            None
        );
    }

    #[test]
    fn content_type_for_path_matches_extension() {
        assert_eq!(content_type_for_path("foo.json"), "application/json");
        assert_eq!(content_type_for_path("foo.png"), "image/png");
        assert_eq!(content_type_for_path("foo.mp4"), "video/mp4");
    }

    #[test]
    fn build_public_url_prefers_cloudfront_then_s3_fallback() {
        assert_eq!(
            build_public_url("bucket", Some("cdn.example.com"), "assets/gifts/a.json"),
            "https://cdn.example.com/assets/gifts/a.json"
        );
        assert_eq!(
            build_public_url("bucket", None, "assets/gifts/a.json"),
            "https://bucket.s3.amazonaws.com/assets/gifts/a.json"
        );
    }

    #[test]
    fn load_asset_files_from_zip_filters_macos_entries() {
        let zip_path =
            std::env::temp_dir().join(format!("assets-import-test-{}.zip", Uuid::new_v4()));

        let file = File::create(&zip_path).unwrap();
        let mut zip = ZipWriter::new(file);
        let options = FileOptions::default();

        zip.add_directory("gifts/", options).unwrap();
        zip.start_file("gifts/lottie/Star Badge.json", options)
            .unwrap();
        zip.write_all(br#"{"ok":true}"#).unwrap();
        zip.start_file("gifts/.DS_Store", options).unwrap();
        zip.write_all(b"junk").unwrap();
        zip.start_file("__MACOSX/gifts/._Star Badge.json", options)
            .unwrap();
        zip.write_all(b"junk").unwrap();
        zip.finish().unwrap();

        let files = load_asset_files_from_zip_path(&zip_path, "gifts").unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].relative_path, "lottie/Star Badge.json");

        let _ = std::fs::remove_file(zip_path);
    }
}
