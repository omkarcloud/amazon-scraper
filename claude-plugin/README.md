# Amazon Price Tracker by Omkar Cloud

Two Amazon jobs in Claude, on live Amazon data:

- **Product research.** Claude finds products worth selling on Amazon, scored from Amazon's own "bought in past month" numbers. [Watch the video](https://www.youtube.com/watch?v=dV1s5_iOdIs) (7 min).
- **Price tracking.** Claude finds the best-selling Amazon products for any keyword, checks their prices every morning, and tells you what changed. [Watch the video](https://www.youtube.com/watch?v=QFvV2sbtgIw) (5 min).

## Product research

```
Find me a product to sell on Amazon in kitchen.
```

The report from the video (16 December 2026, 5 of the 10 ideas):

| Idea | Verdict | Buyers a month | Revenue a month | Typical price | New sellers winning |
|---|---|---|---|---|---|
| Rolling knife sharpener | 🟢 Worth testing | 50,300+ | $3,656,000+ | $54.99 | 8 |
| Titanium cutting board | 🟢 Worth testing | 63,400+ | $3,015,000+ | $57.99 | 7 |
| Sourdough starter kit | 🟢 Worth testing | 36,100+ | $1,567,000+ | $38.98 | 6 |
| Cordless heated lunch box | 🟡 Maybe | 17,500+ | $1,277,000+ | $63.97 | 11 |
| Electric salt and pepper grinder | 🔴 Skip | 124,600+ | $4,079,000+ | $30.99 | 2 |

Name a category or your own product ideas. Claude works in three passes:

1. **Wide.** It reads about 250 products on Amazon's New Releases and Best Sellers and picks ten product ideas.
2. **Screen.** For each idea it reads page one of Amazon and runs the five checks Amazon sellers use (demand, price, room on page one, new sellers winning, sales spread across sellers) for a verdict. Before it starts, Claude asks which Amazon you sell on (recommending your own country's), then which numbers to judge by on it, with a recommended set for the kind of product (furniture is judged differently from vitamins), a stricter one, a looser one, or your own. You can also set them in your message: "price between 30 and 80, at least 5,000 buyers a month".
3. **Deep.** The three best ideas are checked again in one call each: a second search, page two, the brands and sellers behind the top 10, and what their buyers complain about.

You get a ranked table with a sell, maybe or skip verdict for all ten ideas, a best pick and two runners-up checked in depth, and the ten listings to beat and the cost to aim for, for those three and for every other idea that passes.

## Price tracking

```
Find the 10 best-selling robot vacuums on Amazon and track their prices.
```

The report from the video (11 December 2026, 3 of the 10 products):

| Product | Was | Now | Change | Lowest so far |
|---|---|---|---|---|
| Shark AV2501S AI Ultra | $399.99 | $422.53 | 🔴 +$22.54 (+6%) | $399.99 on 10 Dec |
| Tikom G8000 Max | $108.20 | $129.99 | 🔴 +$21.79 (+20%) | $108.20 on 9 Dec |
| iRobot Roomba 105 | $237.48 | $237.48 | ⚪ Same | $237.48 on 9 Dec |

Every report shows each product's old price, new price and change, its lowest price so far, and what else moved: back in stock, low stock, a new seller, a deal, or a target price reached. Say "Run this every morning at 8." to get it daily.

## Install

**In the Claude app** (web or desktop):

1. Open **Plugins** in the sidebar, then click **Add → Add marketplace**.
2. Type `omkarcloud/amazon-scraper`, pick it, then click **Sync**.
3. Open **Amazon Price Tracker by Omkar Cloud** (it holds both skills), add it, and click **Connect**. Sign up to [Omkar Cloud](https://www.omkar.cloud/tools/amazon-scraper?utm_source=github&utm_medium=claude-plugin&utm_campaign=amazon-scraper) with Google, then click **Allow**. Free: 1,000 calls every month, no credit card.

**In Claude Code:**

```bash
claude plugin marketplace add omkarcloud/amazon-scraper
claude plugin install amazon-scraper@omkarcloud
claude mcp login plugin:amazon-scraper:omkar-cloud
```

## Use it

Say to Claude:

- `Find me a product to sell on Amazon in pet supplies.`
- `Is a dog car seat cover worth selling on Amazon?`
- `Find me a product to sell on Amazon in furniture, price over 150 dollars, at least 500 buyers a month.`
- `Compare these ideas: posture corrector, pickleball paddles, cat water fountain.`
- `Find the 10 best-selling robot vacuums on Amazon and track their prices.`
- `Track these Amazon products:` and paste your links.
- `Tell me when the Roomba goes under 220 dollars.`
- `Run this every morning at 8.`

Works with all 23 Amazon marketplaces (amazon.com, amazon.co.uk, amazon.de, amazon.in, ...).

## Pricing

One product research run takes about 20 calls. Each product price-checked uses one call, so a daily check of 10 products takes about 300 calls a month.

| Plan | Calls a month | Research runs a month | Products checked every day |
|---|---|---|---|
| Free | 1,000 | about 50 | about 30 |
| $16 a month | 20,000 | about 1,000 | about 650 |

[See all plans](https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=github&utm_medium=claude-plugin&utm_campaign=amazon-scraper)

## What's inside

| File | What it does |
|---|---|
| `skills/amazon-product-research/SKILL.md` | Product research: the three passes, the checks, the verdicts and the report layout |
| `skills/amazon-price-tracker/SKILL.md` | Price tracking: the steps and the report layout Claude follows |
| `.mcp.json` | Connects Claude to the Omkar Cloud Amazon data |

Questions: [contact us](https://www.omkar.cloud/contact-us).
