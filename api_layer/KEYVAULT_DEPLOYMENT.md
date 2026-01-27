# Azure Key Vault Deployment Guide

## ✅ Deployment Readiness

**Yes, the code is ready for deployment to Azure Web App!**

The implementation includes:
- ✅ Azure Key Vault integration with managed identity authentication
- ✅ Automatic secret name conversion (hyphens ↔ underscores)
- ✅ Error handling with clear startup failures
- ✅ Fallback to .env files for local development
- ✅ Comprehensive logging

## 📋 Key Vault Secrets Reference

### Required Secrets (Must Exist in Key Vault)

These secrets **MUST** be present in Key Vault or the application will fail to start:

| Key Vault Secret Name | Settings Field | Type | Description |
|----------------------|----------------|------|-------------|
| `client-id` | `client_id` | String | Azure Service Principal Client ID for Databricks authentication |
| `client-secret` | `client_secret` | String | Azure Service Principal Client Secret for Databricks authentication |
| `account-id` | `account_id` | String | Databricks Account ID for authentication |

**Note**: Secret names are **case-insensitive** and use **hyphens**. They are automatically converted to underscore format for Settings compatibility.

### Optional Secrets (Have Defaults or Can Be Omitted)

These secrets are optional and will use default values if not present:

| Key Vault Secret Name | Settings Field | Default | Description |
|----------------------|----------------|---------|-------------|
| `dltshr-workspace-url` | `dltshr_workspace_url` | `None` | Reference workspace URL (deprecated - use X-Workspace-URL header instead) |
| `databricks-token` | `databricks_token` | `None` | Cached OAuth token (auto-generated if not provided) |
| `token-expires-at-utc` | `token_expires_at_utc` | `None` | Token expiry (auto-managed) |
| `azure-storage-account-url` | `azure_storage_account_url` | `None` | Azure Storage Account URL for log storage |
| `azure-storage-logs-container` | `azure_storage_logs_container` | `deltashare-logs` | Blob Storage container name for logs |
| `enable-blob-logging` | `enable_blob_logging` | `false` | Enable logging to Azure Blob Storage (use `true` or `false`) |
| `postgresql-connection-string` | `postgresql_connection_string` | `None` | PostgreSQL connection string for critical log storage |
| `enable-postgresql-logging` | `enable_postgresql_logging` | `false` | Enable logging to PostgreSQL (use `true` or `false`) |
| `postgresql-log-table` | `postgresql_log_table` | `application-logs` | PostgreSQL table name for logs |
| `postgresql-min-log-level` | `postgresql_min_log_level` | `WARNING` | Minimum log level: `WARNING`, `ERROR`, or `CRITICAL` |

## 🚀 Deployment Checklist

### Step 1: Create Azure Key Vault Secrets

1. Go to your Azure Key Vault in Azure Portal
2. Navigate to **Secrets** → **Generate/Import**
3. Create the following **required** secrets:

```
Name: client-id
Value: <your-service-principal-client-id>

Name: client-secret
Value: <your-service-principal-secret>

Name: account-id
Value: <your-databricks-account-id>
```

4. (Optional) Create any additional secrets you need from the optional list above

### Step 2: Enable Managed Identity on Web App

1. Go to your Azure Web App in Azure Portal
2. Navigate to **Identity** → **System assigned**
3. Set **Status** to **On**
4. Click **Save**
5. **Copy the Object (principal) ID** - you'll need this in the next step

### Step 3: Grant Key Vault Access to Managed Identity

1. Go to your Azure Key Vault in Azure Portal
2. Navigate to **Access control (IAM)**
3. Click **Add** → **Add role assignment**
4. Select **Key Vault Secrets User** role (or use custom permissions: **Get** and **List** on secrets)
5. Click **Next**
6. Under **Assign access to**, select **Managed identity**
7. Click **Select members** and choose your Web App's managed identity
8. Click **Review + assign**

**Alternative (using Key Vault Access Policies)**:
1. Go to Key Vault → **Access policies**
2. Click **Add Access Policy**
3. Under **Secret permissions**, select **Get** and **List**
4. Under **Select principal**, search for and select your Web App's managed identity
5. Click **Add** then **Save**

### Step 4: Configure Web App Environment Variable

1. Go to your Azure Web App in Azure Portal
2. Navigate to **Configuration** → **Application settings**
3. Click **+ New application setting**
4. Add:
   ```
   Name: AZURE_KEYVAULT_URL
   Value: https://<your-vault-name>.vault.azure.net/
   ```
   **Important**: Include the trailing slash and use `https://`
5. Click **Save**
6. Click **Continue** to apply changes (this will restart the app)

### Step 5: Verify Deployment

1. Check the Web App **Log stream** or **Application Insights** for startup logs
2. Look for log message: `"Configuration loaded successfully"` with `"config_source": "Azure Key Vault (...)"`
3. If you see errors, check:
   - Key Vault URL is correct
   - Managed identity has proper permissions
   - All required secrets exist in Key Vault
   - Secret names use hyphens (e.g., `client-id`, not `client_id`)

## 🔍 Troubleshooting

### Application Fails to Start

**Error**: `"Required secrets missing from Azure Key Vault"`

**Solution**:
- Verify all three required secrets exist: `client-id`, `client-secret`, `account-id`
- Check secret names use hyphens (not underscores)
- Secret names are case-insensitive, but hyphens are required

**Error**: `"Failed to initialize Key Vault client"` or `"Failed to access Key Vault"`

**Solution**:
- Verify managed identity is enabled on Web App
- Check managed identity has **Key Vault Secrets User** role (or Get/List permissions)
- Verify Key Vault URL is correct and accessible
- Check Key Vault network access rules (if enabled)

**Error**: `"Azure Key Vault SDK not installed"`

**Solution**:
- Ensure `azure-keyvault-secrets` is in your `requirements.txt` or `pyproject.toml`
- Rebuild and redeploy the application

### Application Starts but Can't Authenticate to Databricks

**Solution**:
- Verify `client-id`, `client-secret`, and `account-id` values are correct in Key Vault
- Check secret values don't have extra whitespace
- Verify Service Principal has proper Databricks permissions

## 📝 Example Key Vault Secret Values

Here's an example of what your Key Vault secrets should look like:

```
client-id: 12345678-1234-1234-1234-123456789abc
client-secret: abc~DEF123ghi456JKL789mno012PQR345stu678
account-id: 1234567890123456
dltshr-workspace-url: https://adb-1234567890123456.12.azuredatabricks.net
enable-blob-logging: true
azure-storage-account-url: https://mystorageaccount.blob.core.windows.net
azure-storage-logs-container: deltashare-logs
enable-postgresql-logging: false
```

## 🔐 Security Best Practices

1. **Never store secrets in App Settings** when using Key Vault
2. **Use managed identity** instead of service principal credentials
3. **Enable Key Vault soft delete** for recovery
4. **Enable Key Vault purge protection** for production
5. **Use Key Vault access policies** or **RBAC** with least privilege
6. **Enable Key Vault logging** for audit trails
7. **Rotate secrets regularly** - Key Vault supports automatic rotation

## 📚 Additional Resources

- [Azure Key Vault Documentation](https://learn.microsoft.com/azure/key-vault/)
- [Managed Identity for Azure Resources](https://learn.microsoft.com/azure/active-directory/managed-identities-azure-resources/)
- [Key Vault Secrets Client Library for Python](https://learn.microsoft.com/python/api/overview/azure/keyvault-secrets-readme)
