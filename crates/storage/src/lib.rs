use anyhow::{anyhow, Result};
use aws_sdk_s3::Client as S3Client;
use std::sync::Arc;
use uuid::Uuid;

/// Profile image type for uploads
#[derive(Debug, Clone)]
pub enum ProfileImageType {
    Avatar,
    Cover,
}

impl ProfileImageType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Avatar => "avatar",
            Self::Cover => "cover",
        }
    }
}

#[derive(Clone)]
pub struct S3Service {
    client: Arc<S3Client>,
    bucket: String,
    cloudfront_domain: Option<String>,
}

impl S3Service {
    pub async fn new(bucket: String, cloudfront_domain: Option<String>) -> Result<Self> {
        let config = aws_config::load_from_env().await;
        let client = S3Client::new(&config);

        Ok(Self {
            client: Arc::new(client),
            bucket,
            cloudfront_domain,
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn build_public_object_url(&self, s3_key: &str) -> String {
        if let Some(domain) = &self.cloudfront_domain {
            format!("https://{domain}/{s3_key}")
        } else {
            format!("https://{}.s3.amazonaws.com/{s3_key}", self.bucket)
        }
    }

    pub async fn upload_object(
        &self,
        s3_key: &str,
        bytes: Vec<u8>,
        content_type: Option<&str>,
        cache_control: Option<&str>,
    ) -> Result<()> {
        let mut request = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(s3_key)
            .body(bytes.into());

        if let Some(content_type) = content_type {
            request = request.content_type(content_type);
        }

        if let Some(cache_control) = cache_control {
            request = request.cache_control(cache_control);
        }

        request
            .send()
            .await
            .map_err(|e| anyhow!("Failed to upload object to S3 ({s3_key}): {e}"))?;

        Ok(())
    }

    pub async fn list_object_keys(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut list_request = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix);

            if let Some(token) = continuation_token {
                list_request = list_request.continuation_token(token);
            }

            let output = list_request.send().await.map_err(|e| {
                anyhow!(
                    "Failed to list objects in S3 bucket {} with prefix {}: {}",
                    self.bucket,
                    prefix,
                    e
                )
            })?;

            for object in output.contents() {
                if let Some(key) = object.key() {
                    keys.push(key.to_string());
                }
            }

            if output.is_truncated().unwrap_or(false) {
                continuation_token = output
                    .next_continuation_token()
                    .map(|token| token.to_string());
            } else {
                break;
            }
        }

        Ok(keys)
    }

    pub async fn get_object_bytes(&self, s3_key: &str) -> Result<Vec<u8>> {
        let output = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(s3_key)
            .send()
            .await
            .map_err(|e| anyhow!("Failed to fetch object from S3 ({s3_key}): {e}"))?;

        let bytes = output
            .body
            .collect()
            .await
            .map_err(|e| anyhow!("Failed to read S3 object body ({s3_key}): {e}"))?
            .into_bytes()
            .to_vec();

        Ok(bytes)
    }

    pub async fn delete_object(&self, s3_key: &str) -> Result<()> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(s3_key)
            .send()
            .await
            .map_err(|e| anyhow!("Failed to delete object from S3: {e}"))?;
        Ok(())
    }

    fn generate_profile_image_key(user_id: Uuid, image_type: &ProfileImageType) -> String {
        let version = Uuid::new_v4();
        format!(
            "profiles/{}/{}/{}.jpg",
            user_id,
            image_type.as_str(),
            version
        )
    }

    pub async fn upload_profile_image(
        &self,
        user_id: Uuid,
        image_type: &ProfileImageType,
        jpeg_bytes: Vec<u8>,
    ) -> Result<String> {
        let s3_key = Self::generate_profile_image_key(user_id, image_type);

        tracing::info!(
            bucket = %self.bucket,
            s3_key = %s3_key,
            size_bytes = jpeg_bytes.len(),
            "Uploading profile image to S3"
        );

        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(&s3_key)
            .body(jpeg_bytes.into())
            .content_type("image/jpeg")
            .cache_control("public, max-age=31536000")
            .send()
            .await
            .map_err(|e| anyhow!("Failed to upload profile image to S3: {e}"))?;

        Ok(self.build_public_object_url(&s3_key))
    }

    pub fn build_thumbnail_url(&self, s3_key: &str) -> String {
        self.build_public_object_url(s3_key)
    }

    pub async fn generate_signed_url(
        &self,
        s3_key: &str,
        expiration_seconds: u64,
    ) -> Result<String> {
        use aws_sdk_s3::presigning::PresigningConfig;
        use std::time::Duration;

        let presigning_config = PresigningConfig::builder()
            .expires_in(Duration::from_secs(expiration_seconds))
            .build()
            .map_err(|e| anyhow!("Failed to build presigning config: {e}"))?;

        let presigned_request = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(s3_key)
            .presigned(presigning_config)
            .await
            .map_err(|e| anyhow!("Failed to generate presigned URL: {e}"))?;

        Ok(presigned_request.uri().to_string())
    }

    pub async fn health_check(&self) -> Result<()> {
        self.client
            .head_bucket()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|e| anyhow!("S3 health check failed for bucket {}: {}", self.bucket, e))?;

        tracing::debug!("S3 health check passed for bucket: {}", self.bucket);
        Ok(())
    }
}
