---
name: amazon-price-tracker
description: Track Amazon product prices, stock and sellers over time and report what changed since the last check. Use when the user wants to watch Amazon prices, monitor competitor products, get price-drop or back-in-stock alerts, or run a daily Amazon price check. Takes ASINs or Amazon links from any of 23 marketplaces.
---

# Amazon Price Tracker

Checks a list of Amazon products, saves every check to a history file, and reports what changed since the last check: price drops and rises, target prices reached, stock changes, new buy-box sellers and deals.

Live data comes from the Omkar Cloud Amazon Scraper, through the `call_api` tool of the Omkar Cloud MCP server.

## Files

Everything lives in an `amazon-price-tracker/` folder inside the working folder. Create it on the first run.

| File | Holds |
|---|---|
| `watchlist.csv` | The products to track. Header: `asin,country,name,target_price` |
| `price-history.csv` | One row per product per check. Header: `date,asin,country,name,price,currency,list_price,in_stock,stock_text,seller,rating,reviews,deal` |
| `reports/YYYY-MM-DD.md` | The report of each check |

- `country` is the marketplace's 2-letter code (`US`, `GB`, `DE`, ...). An Amazon link carries its own marketplace (amazon.de is `DE`, amazon.co.uk is `GB`); a bare ASIN is `US` unless the user names a marketplace.
- `name` is a short name written once when the product is added: brand and model, under 40 characters, no commas.
- `target_price` is optional: the price the user wants to be told about.
- `in_stock` is `yes` or `no`. `deal` holds Amazon's deal badge, or is empty.

## Steps

1. **Read the watchlist.** If the user gave products, add the new ones: take the ASIN (the 10 characters after `/dp/` or `/gp/product/` in a link), the country, and a target price if they stated one. With no watchlist and no products, ask which products to track.

2. **Fetch the products**, 10 per call, one country per call:

   ```json
   {
     "api": "amazon-scraper",
     "endpoint": "/products/bulk",
     "params": { "products": "B0HJB69GJL,B09B8V1LZ3,B0FXJ8VZ39", "country": "US" },
     "fields": [
       "products.asin", "products.title", "products.link", "products.price",
       "products.availability", "products.buybox.seller.name",
       "products.rating", "products.deal_badge"
     ]
   }
   ```

   One call uses one request of the user's plan, whether it carries 1 product or 10. The reply ends with the calls left this month.

3. **Compare** each product with its latest earlier row in `price-history.csv`.

4. **Append** one row per product to `price-history.csv`. Earlier rows stay as they are.

5. **Write the report** to `reports/YYYY-MM-DD.md` and show it in full.

6. After a first check, offer the daily run in one line: "Want this every morning? Say: run this every morning at 8."

## The report

Use this layout every time, so reports are easy to compare from day to day. Product names link to the product on Amazon. Prices carry the marketplace's currency symbol and two decimals.

```markdown
# Amazon price report: 9 December 2026

**3 changes** in 10 products since 8 December.

## What changed

| Product | Change | Was | Now | Difference |
|---|---|---|---|---|
| [Apple AirPods 5](https://www.amazon.com/dp/B0HJB69GJL) | 🔻 Price drop | \$89.00 | \$79.00 | -\$10.00 (-11%) |
| [Amazon Echo Dot](https://www.amazon.com/dp/B09B8V1LZ3) | 🔺 Price rise | \$39.99 | \$49.99 | +\$10.00 (+25%) |
| [Amazon Kindle 16GB](https://www.amazon.com/dp/B0FXJ8VZ39) | ❌ Out of stock | In Stock | Currently unavailable | |

## All products

| Product | Price | List price | Stock | Seller | Rating |
|---|---|---|---|---|---|
| [Apple AirPods 5](https://www.amazon.com/dp/B0HJB69GJL) | \$79.00 | \$129.00 | In Stock | Amazon.com | 4.4 (929) |

Calls left this month: 983 of 1,000.
```

Changes to report, biggest price drop first:

| Change | When |
|---|---|
| 🔻 Price drop / 🔺 Price rise | The price differs from the last check |
| 🎯 Target reached | The price is at or under `target_price`, and was above it at the last check |
| ❌ Out of stock / ✅ Back in stock | `in_stock` flipped |
| ⚠️ Low stock | Amazon shows "Only N left" and did not at the last check |
| 🏪 New seller | The buy-box seller's name differs from the last check |
| 🏷️ Deal started / Deal ended | The deal badge appeared or went away |

With nothing changed, the "What changed" section is one line: "No changes since 8 December."

On the very first check there is nothing to compare: the summary reads "First check: 10 prices saved. The next check shows what changed." and the "What changed" section is left out. A product added to an existing watchlist gets one "➕ Added" row at its first check.

## Running it every day

When the user asks for a daily or scheduled run, set up a scheduled task if this session can create one, with this folder as its folder and this prompt:

```
Run the Amazon price tracker and show me what changed.
```

Otherwise give them the steps for the Claude desktop app: Code tab, Scheduled, New task, pick this folder, paste the prompt above, choose the time. The task runs on their computer, so the app has to be open and the computer awake at that time. The history file has to be the same file every day, so the task uses this local folder directly (the Worktree option stays off).

## When something is in the way

- **No Omkar Cloud tools in this session.** The user connects Omkar Cloud once: in the plugin's Connectors tab click Connect, or run `/mcp` in Claude Code, and sign in. A free account at https://www.omkar.cloud/tools/amazon-scraper?utm_source=claude-skill&utm_campaign=amazon-price-tracker includes 1,000 calls a month, enough to check 300 products every day.
- **A product comes back with no price.** Amazon shows no featured offer for it right now. Save the row with an empty price, show "No price shown" in the report, and compare again at the next check.
- **A product is missing from the reply.** The ASIN or the marketplace is wrong. Name the product in the report and ask the user to check its link.
- **The plan's calls are used up.** Say so, with the renewal date from the reply, and point to https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=claude-skill&utm_campaign=amazon-price-tracker.
- **No folder to write to** (a chat without file access). Show the report, give the user the updated `price-history.csv` to keep, and ask them to attach it at the next check.
