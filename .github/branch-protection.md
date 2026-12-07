# Branch Protection Rules

Configure the following in **GitHub → Settings → Branches → Add rule** for `main`.

## `main` Branch — Required Settings

| Setting | Value |
|---------|-------|
| Require a pull request before merging | ✅ |
| — Required approving reviews | 1 |
| — Dismiss stale approvals on new commits | ✅ |
| — Require review from Code Owners | ✅ |
| Require status checks to pass before merging | ✅ |
| — Require branches to be up to date | ✅ |
| Require conversation resolution before merging | ✅ |
| Require signed commits | ✅ |
| Do not allow bypassing the above settings | ✅ |
| Restrict who can push to matching branches | Admins / release bot only |

## Required Status Checks

Add each of these as required checks (exact name as shown in GitHub Actions):

```
Secret Scan (Gitleaks) / Gitleaks
Maven Build / Build
Unit Tests / Unit Tests
Integration Tests / Integration Tests
Semgrep SAST / Semgrep
Snyk Dependencies / Snyk Dependencies
SonarQube / SonarQube
```

## Configure via GitHub CLI

```bash
gh api repos/{OWNER}/{REPO}/branches/main/protection \
  --method PUT \
  --header "Accept: application/vnd.github+json" \
  --field required_status_checks='{
    "strict": true,
    "contexts": [
      "Secret Scan (Gitleaks) / Gitleaks",
      "Maven Build / Build",
      "Unit Tests / Unit Tests",
      "Integration Tests / Integration Tests",
      "Semgrep SAST / Semgrep",
      "Snyk Dependencies / Snyk Dependencies",
      "SonarQube / SonarQube"
    ]
  }' \
  --field enforce_admins=true \
  --field required_pull_request_reviews='{
    "dismiss_stale_reviews": true,
    "require_code_owner_reviews": true,
    "required_approving_review_count": 1
  }' \
  --field restrictions=null \
  --field required_conversation_resolution=true
```

## GitHub Secrets (Settings → Secrets → Actions)

| Secret | Description |
|--------|-------------|
| `SONAR_TOKEN` | SonarQube authentication token |
| `SONAR_HOST_URL` | SonarQube server URL (e.g. `https://sonar.example.com`) |
| `SNYK_TOKEN` | Snyk API token |
| `DOCKERHUB_TOKEN` | Docker Hub Personal Access Token |
| `COSIGN_PRIVATE_KEY` | base64-encoded cosign private key *(optional — keyless by default)* |
| `COSIGN_PASSWORD` | Passphrase for cosign key *(required if key-based)* |
| `SEMGREP_APP_TOKEN` | Semgrep Cloud Platform token *(optional)* |
| `GITLEAKS_LICENSE` | Gitleaks enterprise license *(optional)* |

## GitHub Variables (Settings → Variables → Actions)

Non-sensitive config — use **vars**, not secrets.

| Variable | Description | Example |
|----------|-------------|---------|
| `DOCKERHUB_USERNAME` | Docker Hub username | `myorg` |

## Generate Cosign Key Pair (key-based signing)

```bash
# Install cosign
brew install cosign   # macOS
# or: go install github.com/sigstore/cosign/v2/cmd/cosign@latest

# Generate key pair (saves cosign.key + cosign.pub)
cosign generate-key-pair

# Encode the private key for GitHub Secrets
cat cosign.key | base64 | pbcopy   # macOS — paste as COSIGN_PRIVATE_KEY secret

# Publish cosign.pub to your repo for verification
cp cosign.pub .github/cosign.pub
git add .github/cosign.pub && git commit -m "chore: add cosign public key"
```
