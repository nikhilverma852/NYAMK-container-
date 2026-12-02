# NYAMK — Track Any Shipment Container

**NYAMK** is a global multi-carrier container & Bill of Lading (B/L) tracking dashboard powered by **Node.js + Express**, **SQLite (`node:sqlite`)**, and the **Terminal49 v2 API**.

## Features
- **Title & Brand:** `NYAMK` | **Heading:** `Track Any Shipment Container`
- **Track up to 10 containers at once** in parallel (by Container Number or Bill of Lading / B/L Number)
- **Instant Carrier Auto-Detection** (`OOCL`, `COSCO`, `ONE Line`, `Wan Hai`, `CMA CGM`, `Maersk`, `ACL / Grimaldi`, `Evergreen`, `MSC`, `Hapag-Lloyd`, `ZIM`, `HMM`, `SeaLead / Seth`, `Yang Ming`, `PIL`, `SITC`, `Matson`)
- **Production Terminal49 v2 Integration:**
  - `Authorization: Token <API_KEY>` & `application/vnd.api+json`
  - 15-second request timeout + exponential backoff retries on network/timeout/5xx errors
  - Separate handling for HTTP `401`, `403`, `429`, and `5xx` with secret redaction
  - SQLite database cache (`data/nyamk.db`) with automatic stale-cache fallback if Terminal49 is unavailable
  - Verified Terminal49 webhooks (`POST /webhooks/terminal49` with `X-T49-Webhook-Signature` HMAC-SHA256)
  - Admin Health & Diagnostics Dashboard (`/admin`)

---

## Setup & Run Locally

1. **Install dependencies** (requires Node.js 22+):
   ```bash
   npm install
   ```

2. **Configure `.env`** (ignored by git):
   ```bash
   cp .env.example .env
   ```
   Edit `.env`:
   ```env
   TERMINAL49_API_KEY=your_real_terminal49_api_key
   TERMINAL49_WEBHOOK_SECRET=your_terminal49_webhook_secret
   TRACKING_PROVIDER=terminal49
   PORT=8090
   ```

3. **Run automated tests:**
   ```bash
   npm test
   ```

4. **Start the server:**
   ```bash
   npm start
   ```
   - Dashboard: `http://localhost:8090`
   - Admin Diagnostics: `http://localhost:8090/admin`
   - Health Check: `http://localhost:8090/api/health`
   - Webhook Endpoint: `POST /webhooks/terminal49`

---

## Deploy with Docker
```bash
docker build -t nyamk-tracker .
docker run -d -p 8090:8090 --env-file .env --name nyamk nyamk-tracker
```
