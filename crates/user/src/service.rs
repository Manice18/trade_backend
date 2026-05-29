use crate::auth::{create_jwt_token, AuthResponse};
use anyhow::{anyhow, Result};
use db::{DistributedUserQueries, UserQueries};
use shared::types::User;
use uuid::Uuid;

#[derive(Clone)]
pub enum UserService {
    Simple { db: UserQueries },
    Distributed { db: DistributedUserQueries },
}

impl UserService {
    pub fn new(db: UserQueries) -> Self {
        Self::Simple { db }
    }

    pub fn new_distributed(db: DistributedUserQueries) -> Self {
        Self::Distributed { db }
    }

    async fn create_user_inner(
        &self,
        username: &str,
        email: Option<&str>,
        password_hash: Option<&str>,
    ) -> Result<User> {
        match self {
            Self::Simple { db } => db.create_user(username, email, password_hash).await,
            Self::Distributed { db } => db.create_user(username, email, password_hash).await,
        }
    }

    async fn get_user_by_email_inner(&self, email: &str) -> Result<Option<User>> {
        match self {
            Self::Simple { db } => db.get_user_by_email(email).await,
            Self::Distributed { db } => db.get_user_by_email(email).await,
        }
    }

    async fn get_user_by_username_inner(&self, username: &str) -> Result<Option<User>> {
        match self {
            Self::Simple { db } => db.get_user_by_username(username).await,
            Self::Distributed { db } => db.get_user_by_username(username).await,
        }
    }

    async fn get_user_by_id_inner(&self, user_id: Uuid) -> Result<Option<User>> {
        match self {
            Self::Simple { db } => db.get_user_by_id(user_id).await,
            Self::Distributed { db } => db.get_user_by_id(user_id).await,
        }
    }

    pub async fn create_user(&self, username: &str, email: Option<&str>) -> Result<User> {
        self.create_user_inner(username, email, None).await
    }

    pub async fn get_user_by_id(&self, user_id: Uuid) -> Result<Option<User>> {
        self.get_user_by_id_inner(user_id).await
    }

    pub async fn get_user_by_email(&self, email: &str) -> Result<Option<User>> {
        self.get_user_by_email_inner(email).await
    }

    pub async fn get_user_by_username(&self, username: &str) -> Result<Option<User>> {
        self.get_user_by_username_inner(username).await
    }

    pub async fn get_user_by_wallet(&self, wallet_address: &str) -> Result<Option<User>> {
        match self {
            Self::Simple { db } => db.get_user_by_wallet(wallet_address).await,
            Self::Distributed { db } => db.get_user_by_wallet(wallet_address).await,
        }
    }

    pub async fn create_external_wallet_user(
        &self,
        username: Option<&str>,
        email: Option<&str>,
        wallet_address: &str,
        wallet_provider: &str,
    ) -> Result<AuthResponse> {
        self.create_external_wallet_user_with_platform_code(
            username,
            email,
            wallet_address,
            wallet_provider,
            None,
        )
        .await
    }

    pub async fn create_external_wallet_user_with_platform_code(
        &self,
        username: Option<&str>,
        email: Option<&str>,
        wallet_address: &str,
        wallet_provider: &str,
        platform_code_id: Option<Uuid>,
    ) -> Result<AuthResponse> {
        if self.get_user_by_wallet(wallet_address).await?.is_some() {
            return Err(anyhow!("Wallet is already linked to another user"));
        }

        if let Some(email) = email {
            if self.get_user_by_email_inner(email).await?.is_some() {
                return Err(anyhow!("User with this email already exists"));
            }
        }

        if let Some(username) = username {
            if self.get_user_by_username_inner(username).await?.is_some() {
                return Err(anyhow!("User with this username already exists"));
            }
        }

        let user = match self {
            Self::Simple { db } => {
                db.create_external_wallet_user_with_platform_code(
                    username,
                    email,
                    wallet_address,
                    wallet_provider,
                    platform_code_id,
                )
                .await?
            }
            Self::Distributed { db } => {
                db.create_external_wallet_user_with_platform_code(
                    username,
                    email,
                    wallet_address,
                    wallet_provider,
                    platform_code_id,
                )
                .await?
            }
        };

        let token = create_jwt_token(&user.id.to_string())?;

        Ok(AuthResponse { token, user })
    }

    pub async fn link_wallet_to_user(
        &self,
        user_id: Uuid,
        wallet_address: &str,
        wallet_provider: &str,
    ) -> Result<User> {
        match self {
            Self::Simple { db } => {
                db.link_wallet_to_user(user_id, wallet_address, wallet_provider)
                    .await
            }
            Self::Distributed { db } => {
                db.link_wallet_to_user(user_id, wallet_address, wallet_provider)
                    .await
            }
        }
    }

    pub async fn follow_user(&self, follower_id: Uuid, following_id: Uuid) -> Result<()> {
        match self {
            Self::Simple { db } => db.follow_user(follower_id, following_id).await,
            Self::Distributed { db } => db.follow_user(follower_id, following_id).await,
        }
    }

    pub async fn unfollow_user(&self, follower_id: Uuid, following_id: Uuid) -> Result<()> {
        match self {
            Self::Simple { db } => db.unfollow_user(follower_id, following_id).await,
            Self::Distributed { db } => db.unfollow_user(follower_id, following_id).await,
        }
    }

    pub async fn get_followers(&self, user_id: Uuid) -> Result<Vec<User>> {
        match self {
            Self::Simple { db } => db.get_followers(user_id).await,
            Self::Distributed { db } => db.get_followers(user_id).await,
        }
    }

    pub async fn get_following(&self, user_id: Uuid) -> Result<Vec<User>> {
        match self {
            Self::Simple { db } => db.get_following(user_id).await,
            Self::Distributed { db } => db.get_following(user_id).await,
        }
    }

}
