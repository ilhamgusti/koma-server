use async_graphql::{Error, Result};

graphql_enum! {
    pub enum UserPermission {
        InstallExtensions => "INSTALL_EXTENSIONS",
        InstallExternalExtensions => "INSTALL_EXTERNAL_EXTENSIONS",
        UninstallExtensions => "UNINSTALL_EXTENSIONS",
        DownloadChapters => "DOWNLOAD_CHAPTERS",
        AccessNsfw => "ACCESS_NSFW",
        ManageSettings => "MANAGE_SETTINGS",
        ManageUsers => "MANAGE_USERS",
        ManageExtensionStores => "MANAGE_EXTENSION_STORES",
        ManageSourcePreferences => "MANAGE_SOURCE_PREFERENCES",
        ManageCache => "MANAGE_CACHE",
    }
}

graphql_enum! {
    pub enum UserRole {
        Admin => "ADMIN",
        User => "USER",
        Visitor => "VISITOR",
    }
}

/// Suwayomi WebUI opens its login page only when an error contains this exception name.
pub const UNAUTHORIZED_MESSAGE: &str =
    "suwayomi.tachidesk.server.user.UnauthorizedException: Unauthorized";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserType {
    Admin {
        id: i32,
        roles: Vec<UserRole>,
    },
    User {
        id: i32,
        permissions: Vec<UserPermission>,
        roles: Vec<UserRole>,
    },
    Visitor,
}

impl UserType {
    pub fn require_user(&self) -> Result<i32> {
        match self {
            Self::Admin { id, .. } | Self::User { id, .. } => Ok(*id),
            Self::Visitor => Err(Error::new(UNAUTHORIZED_MESSAGE)),
        }
    }

    pub fn require_permissions(&self, permissions: &[UserPermission]) -> Result<()> {
        match self {
            Self::Admin { .. } => Ok(()),
            Self::User {
                permissions: granted,
                ..
            } => {
                if permissions
                    .iter()
                    .all(|permission| granted.contains(permission))
                {
                    Ok(())
                } else {
                    Err(Error::new("Forbidden"))
                }
            }
            Self::Visitor => Err(Error::new(UNAUTHORIZED_MESSAGE)),
        }
    }
}
