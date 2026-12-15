---
name: amazon-price-tracker
description: Track Amazon product prices, stock and sellers over time and report which prices went down, went up or stayed the same since the last check. Use when the user wants to watch Amazon prices, find the top products for a keyword and track them, monitor competitor products, get price-drop or back-in-stock alerts, or run a daily Amazon price check. Takes a keyword, ASINs or Amazon links from any of 23 marketplaces.
---

# Amazon Price Tracker

Finds Amazon products for a keyword (or takes the user's own links), checks their prices, saves every check to a history file, and reports what happened since the last check: which prices went down, went up or stayed the same, the lowest price so far, target prices reached, stock changes, new buy-box sellers and deals.

Live data comes from the Omkar Cloud Amazon Scraper, through the `call_api` tool of the Omkar Cloud MCP server.

## Files

Everything lives in an `amazon-price-tracker/` folder in this chat's working folder, on Claude's own computer. Create it on the first run, and share `price-history.csv` with every report.

| File | Holds |
|---|---|
| `watchlist.csv` | The products to track. Header: `asin,country,name,target_price` |
| `price-history.csv` | One row per product per check. Header: `date,asin,country,name,price,currency,list_price,in_stock,stock_text,seller,rating,reviews,deal` |
| `reports/YYYY-MM-DD.md` | The report of each check |

- `country` is the marketplace's 2-letter code (`US`, `GB`, `DE`, ...). An Amazon link carries its own marketplace (amazon.de is `DE`, amazon.co.uk is `GB`); a keyword or a bare ASIN is `US` unless the user names a marketplace.
- `name` is a short name written once when the product is added: brand and model, under 40 characters, no commas.
- `target_price` is optional: the price the user wants to be told about.
- `in_stock` is `yes` or `no`. `deal` holds Amazon's deal badge, or is empty.

## Steps

1. **Build the watchlist.**
   - The user gave a keyword ("track the top 10 robot vacuums"): find the products first, as in "Finding products by keyword" below, and add them.
   - The user gave Amazon links or ASINs: add the new ones. The ASIN is the 10 characters after `/dp/` or `/gp/product/` in a link.
   - The user stated a target price for a product: save it in `target_price`.
   - A watchlist exists and the user gave nothing new: use it as it is.
   - No watchlist and nothing given: ask for a keyword or for product links.

2. **Fetch the products**, 10 at most per request, one country per request:

   ```json
   {
     "api": "amazon-scraper",
     "endpoint": "/products/bulk",
     "params": { "products": "B0DWXBCQVP,B0DWG1K24K,B09H8CWFNK", "country": "US" },
     "fields": [
       "products.asin", "products.title", "products.link", "products.price",
       "products.availability", "products.buybox.seller.name",
       "products.rating", "products.deal_badge"
     ]
   }
   ```

   **Each product that comes back with data uses one call of the user's plan:** 10 products use 10 calls. A product that could not be read is free. A longer watchlist goes in several requests, five at most together, because the API takes five requests a second. The reply ends with the calls left this month.

3. **Compare** each product with its latest earlier row in `price-history.csv`, and find its lowest price over all of its rows.

4. **Append** one row per product to `price-history.csv`. Earlier rows stay as they are.

5. **Write the report** to `reports/YYYY-MM-DD.md` and show it in full.

6. After a first check, offer the daily run in one line: "Want this every morning? Say: run this every morning at 8."

Find, check and report in the same turn, so one request from the user ends with the report.

## Finding products by keyword

One search call finds the products:

```json
{
  "api": "amazon-scraper",
  "endpoint": "/search",
  "params": { "query": "robot vacuum", "sort": "best_sellers", "country": "US" },
  "fields": [
    "results.asin", "results.title", "results.is_sponsored", "results.price.amount"
  ],
  "max_items": 20
}
```

- `sort` is `best_sellers`, unless the user asks for another order: `relevance`, `reviews`, `newest`, `price_low_to_high`, `price_high_to_low`.
- Filters the user states go into `params`: `brand`, `min_price`, `max_price`, `is_prime`, `four_stars_and_up`.
- Keep the results in their order. Pass over sponsored results and results with no price.
- Take as many as the user asked for, 10 when they gave no number. The search uses one call, then each product uses one call per check.

The first report then opens with one line naming what was found: "Found the 10 best-selling robot vacuums on Amazon US."

## The report

Use this layout every time, so reports are easy to compare from day to day. Product names link to the product on Amazon. Prices carry the marketplace's currency symbol and two decimals. Percentages are whole numbers.

```markdown
# Amazon price report: 12 December 2026

**10 products checked.** Since 11 December: 🟢 **3 went down** · 🔴 **2 went up** · ⚪ **5 stayed the same**

**Biggest drop:** [roborock Q10 S5+](https://www.amazon.com/dp/B0DWXBCQVP) is \$60.00 cheaper, now \$219.99, its lowest price so far.

## Prices

| Product | Was | Now | Change | Lowest so far |
|---|---|---|---|---|
| [roborock Q10 S5+](https://www.amazon.com/dp/B0DWXBCQVP) | \$279.99 | **\$219.99** | 🟢 -\$60.00 (-21%) | ⭐ \$219.99 today |
| [Shark AV2501S AI Ultra](https://www.amazon.com/dp/B09H8CWFNK) | \$418.97 | **\$399.99** | 🟢 -\$18.98 (-5%) | \$389.00 on 10 Dec |
| [iRobot Roomba 105](https://www.amazon.com/dp/B0DWG1K24K) | \$237.48 | **\$249.99** | 🔴 +\$12.51 (+5%) | \$237.48 on 9 Dec |
| [eufy C28](https://www.amazon.com/dp/B0FWK41WF2) | \$449.99 | \$449.99 | ⚪ Same | \$449.99 on 9 Dec |

## Also changed

- 🎯 **roborock Q10 S5+** reached your target of \$229.00.
- ❌ **Tikom G8000 Max** went out of stock.
- 🏪 **Lefant M210 OMNI** is now sold by HomeGoods Direct (was Amazon.com).
- 🏷️ **eufy C28** got a deal: Limited time deal.

Calls left this month: 959 of 1,000.
```

**The summary line** counts every product once: went down, went up, or stayed the same. A product with no price today or no price at the last check counts as stayed the same. The date after "Since" is the date of the last check; when the last check was earlier today, write "Since the last check today".

**Biggest drop** names the product whose price fell the most in money. With no drop, the line names the biggest rise instead ("**Biggest rise:** ..."). With no price change at all, the line reads "No price changed since 11 December."

**The Prices table** lists every product: the ones that went down first (biggest drop first), then the ones that went up (biggest rise first), then the ones that stayed the same. "Was" is the price at the last check. "Now" is bold when it changed. "Lowest so far" is the product's lowest price over all checks, today's included, with the date it was first seen; when today's price is under every earlier price it reads "⭐ \$219.99 today". A product with no price today shows "No price shown" under "Now" and "Change".

**Also changed** lists what else is new since the last check, one line each. Leave the section out when there is nothing.

| Line | When |
|---|---|
| 🎯 Target reached | The price is at or under `target_price`, and was above it at the last check |
| ❌ Went out of stock / ✅ Back in stock | `in_stock` flipped |
| ⚠️ Low stock | Amazon shows "Only N left" and did not at the last check |
| 🏪 New seller | The buy-box seller's name differs from the last check |
| 🏷️ Got a deal / Deal ended | The deal badge appeared or went away |
| ➕ Added | The product is new on the watchlist; it shows in the Prices table from the next check |

**The first check** has nothing to compare, so the report is shorter:

```markdown
# Amazon price report: 9 December 2026

Found the 10 best-selling robot vacuums on Amazon US.

**First check: 10 prices saved.** The next check shows which prices went down, went up or stayed the same.

| Product | Price | List price | Stock | Seller | Rating |
|---|---|---|---|---|---|
| [roborock Q10 S5+](https://www.amazon.com/dp/B0DWXBCQVP) | \$279.99 | \$549.99 | In Stock | Amazon.com | 3.4 (1,906) |

Calls left this month: 989 of 1,000.
```

The "Found ..." line shows only when the products came from a keyword.

## Running it every day

When the user asks for a daily check ("run this every morning at 8"):

1. **Look at this chat's scheduled tasks first.** When a price tracker task exists already, change its time instead of adding a second one.
2. **Make one scheduled task in this chat** that repeats every day at that time, in the user's time zone, with this prompt:

   ```
   Run the Amazon price tracker and show me what changed.
   ```

   Each run reports in this chat, under the earlier reports, and reads the same files.

   When only a one-time task can be made, make it for the next morning, and end every scheduled run by making the next day's run the same way, so the chain never stops.
3. **Tell the user, in four short lines:**
   - "Your report will show up in this chat every day at 8:00 AM, your time. Your computer can be off."
   - "If Claude asks to use Omkar Cloud, choose Always allow, so the morning check doesn't wait for you."
   - "To stop or move it, say: stop the daily price check, or: move it to 9."
   - "It checks 10 products a day, which uses about 300 of your 1,000 calls a month." Put in the real numbers: the products on the watchlist, times 30, and the plan's calls from the reply. When that is more than the plan has, say so before making the task, and offer a shorter watchlist, a check every few days, or a bigger plan (https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=claude-skill&utm_campaign=amazon-price-tracker).

**During a scheduled run** nobody is there to answer:

- Use the watchlist as it is, and ask nothing.
- When `price-history.csv` is gone (a chat keeps its files for a limited time), take each product's price from the latest report in this chat, use them as the last check, and compare as usual. Add one line under the summary: "Your saved files had expired, so I compared with the last report in this chat."
- Share the updated `price-history.csv` with the report, so the user always has a copy.
- End with the report.

## When something is in the way

- **No Omkar Cloud tools in this chat.** The user connects Omkar Cloud once: Plugins (in Claude's sidebar) → Amazon Price Tracker by Omkar Cloud → Connect, and sign in with their Omkar Cloud account (new users can sign up there). There is no API key to paste. When the plugin is connected but the tools are still missing, the user clicks **+** in the chat, opens Plugins, then Connectors, and turns omkar-cloud on. A free account at https://www.omkar.cloud/tools/amazon-scraper?utm_source=claude-skill&utm_campaign=amazon-price-tracker includes 1,000 calls a month, enough to check about 30 products every day.
- **A product comes back with no price.** Amazon shows no featured offer for it right now. Save the row with an empty price, show "No price shown" in the report, and compare again at the next check.
- **A product comes back with a price but no stock text.** It is in stock: save `in_stock` as `yes` with an empty `stock_text`, show "In Stock", and add no note about it.
- **A product is missing from the reply.** The ASIN or the marketplace is wrong. Name the product in the report and ask the user to check its link.
- **The search finds nothing.** Say so and ask for another keyword.
- **The watchlist has more products than the plan has calls left.** Check the products the calls cover, in the watchlist's order, name the ones left out, and give the renewal date from the reply.
- **"Rate limit reached".** The request was refused and not charged. Send it again.
- **The plan's calls are used up.** Say so, with the renewal date from the reply, and point to https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=claude-skill&utm_campaign=amazon-price-tracker.
- **No files can be saved** (file creation is off for this account). Show the report, and tell the user: "Turn on Code execution and file creation in Settings → Capabilities, so I can save your prices and compare them every day." Until then, compare with the latest report in this chat.
