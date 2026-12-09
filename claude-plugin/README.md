# Amazon Price Tracker by Omkar Cloud

Claude finds the best-selling Amazon products for any keyword, checks their prices every morning, and tells you what changed.

```
# Amazon price report: 12 December 2026

10 products checked. Since 11 December: 🟢 3 went down · 🔴 2 went up · ⚪ 5 stayed the same

Biggest drop: roborock Q10 S5+ is $60.00 cheaper, now $219.99, its lowest price so far.
```

Every report shows each product's old price, new price and change, its lowest price so far, and what else moved: back in stock, low stock, a new seller, a deal, or a target price reached.

## Install

1. Create a free account at [omkar.cloud](https://www.omkar.cloud/tools/amazon-scraper?utm_source=github&utm_medium=claude-plugin&utm_campaign=amazon-price-tracker). No credit card.
2. In Claude, open **Customize → Plugins → Add → Add marketplace**, type `omkarcloud/amazon-scraper`, and click **Install**.
3. In the plugin's **Connectors** tab, click **Connect** and sign in with your Omkar Cloud account.

In Claude Code:

```
/plugin install amazon-scraper --marketplace omkarcloud/amazon-scraper
```

## Use it

Say to Claude:

- `Find the 10 best-selling robot vacuums on Amazon and track their prices.`
- `Track these Amazon products:` and paste your links.
- `Tell me when the Roomba goes under 220 dollars.`
- `Run this every morning at 8.`

Works with all 23 Amazon marketplaces (amazon.com, amazon.co.uk, amazon.de, amazon.in, ...).

## Pricing

One call checks 10 products.

| Plan | Calls a month | Products checked every day |
|---|---|---|
| Free | 1,000 | about 300 |
| $16 a month | 20,000 | about 6,600 |

[See all plans](https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=github&utm_medium=claude-plugin&utm_campaign=amazon-price-tracker)

## What's inside

| File | What it does |
|---|---|
| `skills/amazon-price-tracker/SKILL.md` | The steps and the report layout Claude follows |
| `.mcp.json` | Connects Claude to the Omkar Cloud Amazon data |

Questions: [contact us](https://www.omkar.cloud/contact-us).
