# Publishing Guide

Step-by-step instructions to publish this portfolio to GitHub.

## Prerequisites

- GitHub account (fresh or reset for portfolio positioning)
- [GitHub CLI](https://cli.github.com/) (`gh auth login`)

## 1. Profile README

> **GitHub handle:** `sharath-dataengineer`

Create a **public** repo named exactly your username (e.g. `github.com/sharath-dataengineer/sharath-dataengineer`):

```bash
gh repo create YOUR_GITHUB_USERNAME --public --description "Data Engineer"
cd YOUR_GITHUB_USERNAME
cp ../sharathrama-dataengineer-portfolio/profile/README.md ./README.md
git add README.md && git commit -m "Add profile README"
git push -u origin main
```

## 2. Publish Flagship Repos

From the portfolio directory, for each repo:

```bash
PORTFOLIO=~/Documents/sharathrama-dataengineer-portfolio
REPOS=(
  autonomous-data-platform
  data-platform-reference-architecture
  data-engineering-playbook
  metadata-copilot
  iceberg-health-monitor
  spark-performance-playbook
)

for repo in "${REPOS[@]}"; do
  cd "$PORTFOLIO/$repo"
  git init
  git add .
  git commit -m "Initial commit: production-grade $repo"
  gh repo create "$repo" --public --source=. --remote=origin --push
done
```

## 3. Pin Repositories

On GitHub → Your Profile → Customize pins → select all six flagship repos.

## 4. Customize

Before publishing, confirm in `profile/README.md`:

- ✅ Email — already set to `rama.sharathchandra91@gmail.com`
- ✅ LinkedIn — already set to `linkedin.com/in/sharathchandrarama`
- ⬜ GitHub username — replace all `sharathchandra` with your actual handle (see step 1 note above)

## 5. Optional: Add Topics

```bash
gh repo edit --add-topic data-engineering,spark,iceberg,kafka,lakehouse
```
