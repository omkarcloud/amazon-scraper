# Amazon Price Tracker by Omkar Cloud

Two Amazon jobs in Claude, on live Amazon data:

- **Price tracking.** Claude finds the best-selling Amazon products for any keyword, checks their prices every morning, and tells you what changed.
- **Product research.** Claude finds products worth selling, scored from Amazon's own "bought in past month" numbers.

## Price tracking

```
# Amazon price report: 12 December 2026

10 products checked. Since 11 December: 🟢 3 went down · 🔴 2 went up · ⚪ 5 stayed the same

Biggest drop: roborock Q10 S5+ is $60.00 cheaper, now $219.99, its lowest price so far.
```

Every report shows each product's old price, new price and change, its lowest price so far, and what else moved: back in stock, low stock, a new seller, a deal, or a target price reached.

## Product research

```
# Amazon product research: Kitchen & Dining (US), 12 December 2026

Best pick: titanium cutting board 🟢 Worth testing
The top 10 listings have 44,000+ buyers a month and make at least $2,209,000 a month.
Five sellers with under 100 reviews already sell 300+ a month, and the idea holds on a second search.

Runners-up: rolling knife sharpener 🟢 and sourdough starter kit 🟡.

What I went through: 250 products on Amazon's lists → 10 ideas → 480 listings on page one
→ 3 finalists checked again on a second search and page two.
```

Name a category or your own product ideas. Claude works in three passes:

1. **Wide.** It reads about 250 products on Amazon's New Releases and Best Sellers and picks ten product ideas.
2. **Screen.** For each idea it reads page one of Amazon and runs the five checks Amazon sellers use (demand, price, room on page one, new sellers winning, sales spread across sellers) for a verdict. Before it starts, Claude asks which numbers to judge by, with a recommended set for the kind of product (furniture is judged differently from vitamins), a stricter one, a looser one, or your own. You can also set them in your message: "price between 30 and 80, at least 5,000 buyers a month".
3. **Deep.** The three best ideas are checked again in one call each: a second search, page two, the brands and sellers behind the top 10, and what their buyers complain about.

You get a ranked table with a sell, maybe or skip verdict for all ten ideas, a best pick with the ten listings to beat and the cost to aim for, and two runners-up.

## Install

1. Create a free account at [omkar.cloud](https://www.omkar.cloud/tools/amazon-scraper?utm_source=github&utm_medium=claude-plugin&utm_campaign=amazon-price-tracker). No credit card.
2. In Claude, open **Plugins → Add → Add marketplace**, type `omkarcloud/amazon-scraper`, and add the plugin.
3. On the plugin's page, click **Connect** and sign in with your Omkar Cloud account.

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
- `Find me a product to sell on Amazon in pet supplies.`
- `Is a dog car seat cover worth selling on Amazon?`
- `Find me a product to sell on Amazon in furniture, price over 150 dollars, at least 500 buyers a month.`
- `Compare these ideas: posture corrector, pickleball paddles, cat water fountain.`

Works with all 23 Amazon marketplaces (amazon.com, amazon.co.uk, amazon.de, amazon.in, ...).

## Pricing

Each product checked uses one call, so a daily check of 10 products takes about 300 calls a month. One product research run takes about 19 calls.

| Plan | Calls a month | Products checked every day | Research runs a month |
|---|---|---|---|
| Free | 1,000 | about 30 | about 50 |
| $16 a month | 20,000 | about 650 | about 1,000 |

[See all plans](https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=github&utm_medium=claude-plugin&utm_campaign=amazon-price-tracker)

## What's inside

| File | What it does |
|---|---|
| `skills/amazon-price-tracker/SKILL.md` | Price tracking: the steps and the report layout Claude follows |
| `skills/amazon-product-research/SKILL.md` | Product research: the three passes, the checks, the verdicts and the report layout |
| `.mcp.json` | Connects Claude to the Omkar Cloud Amazon data |

Questions: [contact us](https://www.omkar.cloud/contact-us).
