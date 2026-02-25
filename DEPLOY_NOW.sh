#!/bin/bash

# Agentic DB - One-Command Deployment to GitHub & Streamlit Cloud
# This script completes the deployment setup

echo "╔════════════════════════════════════════════════════════════════╗"
echo "║        Agentic DB - Deploy to Streamlit Cloud                 ║"
echo "╚════════════════════════════════════════════════════════════════╝"
echo ""

# Check if GitHub username is provided
if [ -z "$1" ]; then
    echo "Usage: ./DEPLOY_NOW.sh YOUR_GITHUB_USERNAME"
    echo ""
    echo "Example: ./DEPLOY_NOW.sh john-doe"
    echo ""
    echo "Steps:"
    echo "  1. Create a GitHub account (if needed): https://github.com/signup"
    echo "  2. Get your GitHub username"
    echo "  3. Run: ./DEPLOY_NOW.sh your-github-username"
    echo ""
    exit 1
fi

GITHUB_USER=$1
REPO_URL="https://github.com/$GITHUB_USER/agentic-db.git"

echo "GitHub Username: $GITHUB_USER"
echo "Repository URL: $REPO_URL"
echo ""
echo "Press Enter to continue, or Ctrl+C to cancel..."
read

cd "/Users/Patron/Desktop/Agentic DB" || exit 1

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 1: Configure Git"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
git config user.name "Agentic DB" || true
git config user.email "noreply@agentic-db.local" || true

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 2: Add Remote Repository"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
git remote remove origin 2>/dev/null || true
git remote add origin "$REPO_URL"
echo "✓ Remote added: $REPO_URL"

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 3: Set Default Branch to 'main'"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
git branch -M main
echo "✓ Branch renamed to 'main'"

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Step 4: Push to GitHub"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "IMPORTANT: You will be prompted for GitHub credentials:"
echo "  - If using HTTPS: Enter your GitHub username and Personal Access Token"
echo "    (Create token at: https://github.com/settings/tokens)"
echo "  - If using SSH: Make sure SSH key is configured"
echo ""
echo "Pushing code..."

if git push -u origin main; then
    echo ""
    echo "✓ Successfully pushed to GitHub!"
else
    echo ""
    echo "✗ Push failed. Check:"
    echo "  1. GitHub credentials are correct"
    echo "  2. Personal access token has correct permissions"
    echo "  3. Repository exists at: $REPO_URL"
    exit 1
fi

echo ""
echo "╔════════════════════════════════════════════════════════════════╗"
echo "║              DEPLOYMENT COMPLETE!                             ║"
echo "╚════════════════════════════════════════════════════════════════╝"
echo ""
echo "NEXT STEPS:"
echo ""
echo "1. Go to: https://share.streamlit.io"
echo "2. Click 'New app'"
echo "3. Select your repository:"
echo "   Repository: $GITHUB_USER/agentic-db"
echo "   Branch: main"
echo "   Main file: streamlit_app.py"
echo "4. Click 'Deploy'"
echo ""
echo "Your app will be live at:"
echo "  https://$GITHUB_USER-agentic-db.streamlit.app"
echo ""
echo "Documentation: STREAMLIT_CLOUD_DEPLOYMENT.md"
echo ""
