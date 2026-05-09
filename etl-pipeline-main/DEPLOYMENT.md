# ETL Pipeline - Free Cloud Deployment Guide

This guide deploys your ETL pipeline to the cloud for FREE using:
- **Railway** (MySQL database - free tier)
- **Render** (FastAPI backend - free tier)

---

## STEP 1: Push to GitHub

```bash
# Initialize git if not already done
git init

# Add all files
git add .

# Commit
git commit -m "Production-ready ETL pipeline"

# Create GitHub repo and push
# Go to https://github.com/new
# Create repo called "etl-pipeline"
# Then run:
git remote add origin https://github.com/YOUR_USERNAME/etl-pipeline.git
git branch -M main
git push -u origin main
```

---

## STEP 2: Create Railway MySQL Database (FREE)

1. Go to **https://railway.app** and sign up with GitHub
2. Click **"+ New Project"**
3. Select **"Provision MySQL"**
4. Wait for database to be created (~1 minute)
5. Click on the MySQL service
6. Go to **"Variables"** tab
7. Copy these values for later:
   - `MYSQLHOST` (e.g., `abc123.railway.app`)
   - `MYSQLUSER` (e.g., `root`)
   - `MYSQLPASSWORD` (random string)
   - `MYSQLDATABASE` (e.g., `railway`)
   - `MYSQLPORT` (e.g., `3306`)

8. **Import the database schema:**
   - Go to your local terminal
   - Run this command with your Railway credentials:
   ```bash
   mysql -h YOUR_RAILWAY_HOST -P YOUR_RAILWAY_PORT -u YOUR_RAILWAY_USER -pYOUR_RAILWAY_PASSWORD YOUR_RAILWAY_DATABASE < website_dump.sql
   ```

---

## STEP 3: Deploy on Render (FREE)

1. Go to **https://render.com** and sign up with GitHub
2. Click **"New +"** and select **"Web Service"**
3. Connect your GitHub repository
4. Configure:
   - **Name**: `etl-pipeline-api`
   - **Region**: Choose closest to you
   - **Branch**: `main`
   - **Runtime**: `Python 3`
   - **Build Command**: `pip install -r requirements.txt`
   - **Start Command**: `uvicorn src.api.main:app --host 0.0.0.0 --port $PORT`
   - **Instance Type**: `Free`

5. Add **Environment Variables**:
   | Key | Value |
   |-----|-------|
   | DB_HOST | (Railway MYSQLHOST) |
   | DB_PORT | (Railway MYSQLPORT) |
   | DB_USER | (Railway MYSQLUSER) |
   | DB_PASSWORD | (Railway MYSQLPASSWORD) |
   | DB_NAME | (Railway MYSQLDATABASE) |
   | LOG_LEVEL | INFO |

6. Click **"Deploy Web Service"**
7. Wait 3-5 minutes for deployment

---

## STEP 4: Get Your Public URL

After deployment completes, Render gives you a URL like:
```
https://etl-pipeline-api.onrender.com
```

---

## STEP 5: Validate All Endpoints

Test your deployed API:

```bash
# Health check
curl https://YOUR-APP.onrender.com/health

# Expected: {"status":"healthy","database":"connected",...}

# View dashboard
# Open: https://YOUR-APP.onrender.com/dashboard

# Run pipeline
curl -X POST https://YOUR-APP.onrender.com/run-pipeline \
  -H "Content-Type: application/json" \
  -d '{"pipeline": "all"}'

# View metrics
curl https://YOUR-APP.onrender.com/metrics

# View Swagger docs
# Open: https://YOUR-APP.onrender.com/docs
```

---

## Environment Variables Summary

| Variable | Source | Example |
|----------|--------|---------|
| DB_HOST | Railway | `abc123.railway.app` |
| DB_PORT | Railway | `3306` |
| DB_USER | Railway | `root` |
| DB_PASSWORD | Railway | `abc123xyz...` |
| DB_NAME | Railway | `railway` |
| RENDER_EXTERNAL_URL | Auto | `https://etl-pipeline-api.onrender.com` |

---

## Free Tier Limits

| Service | Limit |
|---------|-------|
| Railway MySQL | 1GB storage, shared CPU |
| Render Web Service | 750 hours/month, sleeps after 15min inactivity |

---

## Cold Start Mitigation

The app includes automatic self-ping every 5 minutes to prevent sleeping.
First load may take 10-30 seconds if the app was sleeping.

---

## Redeploy Instructions

1. Make changes locally
2. Commit and push to GitHub:
   ```bash
   git add .
   git commit -m "Your changes"
   git push
   ```
3. Render auto-deploys on push (no action needed)

---

## Troubleshooting

### Database connection fails
- Check Railway MySQL is running
- Verify environment variables match exactly
- Check Railway dashboard for connection string

### App won't start
- Check Render logs for errors
- Verify `requirements.txt` has correct packages
- Check Python version in `runtime.txt`

### Cold start too slow
- Self-ping runs every 5 minutes
- First request wakes the server
- Subsequent requests are fast

---

## Public URLs (After Deployment)

- **API Root**: `https://YOUR-APP.onrender.com/`
- **Dashboard**: `https://YOUR-APP.onrender.com/dashboard`
- **Health**: `https://YOUR-APP.onrender.com/health`
- **Swagger Docs**: `https://YOUR-APP.onrender.com/docs`
- **Metrics**: `https://YOUR-APP.onrender.com/metrics`
- **Status**: `https://YOUR-APP.onrender.com/status`
