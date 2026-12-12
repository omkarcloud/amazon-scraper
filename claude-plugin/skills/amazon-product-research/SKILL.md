---
name: amazon-product-research
description: Find products worth selling on Amazon from live Amazon data. Takes a category ("find me a product to sell in pet supplies") or the user's own product ideas ("is a dog car seat cover worth selling?"), reads the first page of Amazon for each idea (prices, reviews, ratings, Amazon's own "bought in past month" numbers), scores it against the rules Amazon sellers use, and reports a ranked table with a sell, maybe or skip verdict, the listings to beat and what their buyers complain about. Use for Amazon FBA product research, private label ideas, niche validation, competitor checks, "what should I sell on Amazon" and "is this product worth selling". Works on 23 Amazon marketplaces.
---

# Amazon Product Research

Answers "which product should I sell on Amazon?" with numbers from Amazon itself. For each product idea it reads the first page of Amazon search, adds up what the top listings sell, runs five checks that Amazon sellers use to accept or drop an idea, and reports a verdict. Then it shows the listings to beat and what their buyers complain about.

Live data comes from the Omkar Cloud Amazon Scraper, through the `call_api` tool of the Omkar Cloud MCP server. The sales numbers are Amazon's own "bought in past month" lines, the ones shown on the search page.

## Steps

1. **Get the ideas.**
   - The user named a category ("pet supplies", "kitchen"): find 5 ideas in it, as in "Finding ideas in a category" below.
   - The user gave one or more product ideas: use them as given, up to 8.
   - Nothing given: ask for a category or a product idea.
2. **Check each idea** with one search call, as in "Checking an idea". Send the search calls together, in one step, when the chat can run several tool calls at once: the report comes much sooner.
3. **One idea given and it is not 🟢:** look for a narrower version of it, as in "Narrowing an idea".
4. **Pick the best idea**: the best verdict first, then the most new sellers winning, then the most buyers.
5. **Find the edge** for the best idea, as in "Finding the edge".
6. **Write the report** to `amazon-product-research/<idea-or-category>-YYYY-MM-DD.md`, save the top 10 listings of every idea to `amazon-product-research/<idea-or-category>-YYYY-MM-DD.csv`, and show the report in full. The folder holds these two files and nothing else.

Find, check and report in the same turn, so one request from the user ends with the report. A category run uses about 10 calls of the user's plan, one idea uses 4 to 8.

The marketplace is `US` unless the user names another one ("on Amazon UK" is `GB`, "amazon.de" is `DE`). Pass it as `country` on every call.

## Finding ideas in a category

Two calls read what is selling in the category right now: its New Releases and its Best Sellers.

```json
{
  "api": "amazon-scraper",
  "endpoint": "/best-sellers",
  "params": { "category": "pet-supplies", "list_type": "new_releases", "country": "US" },
  "fields": ["items.rank", "items.asin", "items.title", "items.price.amount", "items.rating.count"],
  "max_items": 50
}
```

The second call is the same with `"list_type": "best_sellers"`.

`category` is the department's path. The common ones on the US marketplace:

| Department | Path | Department | Path |
|---|---|---|---|
| Pet Supplies | `pet-supplies` | Sports & Outdoors | `sporting-goods` |
| Kitchen & Dining | `kitchen` | Tools & Home Improvement | `hi` |
| Home & Kitchen | `home-garden` | Patio, Lawn & Garden | `lawn-garden` |
| Health & Household | `hpc` | Office Products | `office-products` |
| Beauty & Personal Care | `beauty` | Automotive | `automotive` |
| Toys & Games | `toys-and-games` | Baby | `baby-products` |
| Arts, Crafts & Sewing | `arts-crafts` | Electronics | `electronics` |

For another department, another marketplace, or a subcategory ("dog toys"), read the paths with `/best-sellers/categories` (no `category` lists the departments; a department's path lists its subcategories) and use the one that fits. A subcategory gives sharper ideas than a whole department.

Pick **5 ideas** from the two lists:

- An idea is a **type of product**, written as the 2 to 4 words a shopper types into Amazon: "interactive dog ball", "cat water fountain". Brand names stay out of it.
- Favour a type that shows up several times in New Releases from different sellers with few reviews: shoppers are buying it and nobody owns it yet.
- Favour types a small seller can make and ship: simple, small, light, sold all year.
- Pass over food, medicine and supplements, products of a big brand, Amazon's own devices, gift cards, books and media, and anything with a licensed character.
- Keep the five different from each other.

## Checking an idea

One search call per idea:

```json
{
  "api": "amazon-scraper",
  "endpoint": "/search",
  "params": { "query": "interactive dog ball", "country": "US" },
  "fields": [
    "results.position", "results.asin", "results.title", "results.link",
    "results.is_sponsored", "results.price.amount", "results.rating",
    "results.bought_past_month", "results.badges.is_best_seller"
  ],
  "max_items": 48
}
```

`max_items` is 48, so the whole first page comes back.

**Which listings count.** Go down the results in their order and keep a listing when it is not sponsored and has a price. Listings with the same review count and the same rating are variants of one product (colours, sizes): keep the first and drop the rest, so one product is counted once. A listing with no reviews yet is always kept. The **top 10** are the first ten listings kept. The **page** is every listing kept.

**The numbers.** `bought_past_month` is Amazon's "N+ bought in past month" line as a number; a listing without the line counts as 0. Amazon rounds it down and shows nothing under 50, so every total is a floor: write it with a `+` and say "at least".

| Number | How |
|---|---|
| Buyers a month | Sum of `bought_past_month` over the top 10 |
| Revenue a month | Sum of price × `bought_past_month` over the top 10, rounded down to the thousand |
| Typical price | Median price of the top 10 |
| Under 500 reviews | How many of the top 10 have fewer than 500 reviews |
| New sellers winning | Listings on the page with 300+ bought and fewer than 100 reviews |
| Biggest share | The top-10 listing with the most revenue, as a share of the top-10 revenue |
| Weak but selling | Listings on the page with 300+ bought and a rating under 4.0 |

Do the sums with code when this chat can run code, and by hand otherwise. Give the code only five numbers per listing (position, price, bought, reviews, rating), one short line per listing, with no titles and no links: typing them out is what makes a run slow. Every number in the report comes from these results.

**The five checks.** These are the rules Amazon sellers use to accept or drop an idea.

| Check | Passes when | What it tells |
|---|---|---|
| Demand | The top 10 have 3,000+ buyers a month | People buy this, about 300 a month per listing |
| Price | The typical price is 20 to 70 | Under 20 the fees leave little; over 70 each unit ties up a lot of money |
| Room | 5 or more of the top 10 have under 500 reviews | Page one is not locked up by listings with thousands of reviews |
| New sellers winning | 3 or more listings on the page | Sellers who started lately already sell 300+ a month |
| Spread | The biggest share is 50% or less | Sales are shared; one listing does not own the idea |

The price band is in the marketplace's own currency for dollars, pounds and euros; for other currencies use the same band converted from US dollars. Outside the US the Demand check passes at 1,500+ buyers, and New sellers winning counts listings with 150+ bought.

**The verdict.**

| Verdict | When |
|---|---|
| 🟢 Worth testing | All five checks pass |
| 🟡 Maybe | Four checks pass, Demand among them |
| 🔴 Skip | Three or fewer pass, or Demand fails |

**Flags.** Read the top 10 titles and add a ⚠️ flag for each of these that applies. A flag does not change the verdict; it tells the user what to look at before spending money.

| Flag | When |
|---|---|
| ⚠️ Big brand | Names every shopper knows (Shark, Purina, Nike) hold top-10 places |
| ⚠️ Needs approval | Supplements, medicine, skin and beauty products, baby products, food, batteries |
| ⚠️ Seasonal | Sold for one season or one holiday |
| ⚠️ Fragile or bulky | Glass, ceramic, or large and heavy: costly to ship and to store |
| ⚠️ Electronics | Has a motor, a battery or a screen: more returns and more that can break |
| ⚠️ Licensed | Characters, teams or logos that belong to someone |
| ⚠️ Price war | The top 10 prices sit within a few dollars of each other |
| ⚠️ Passing trend | A toy or gadget that took off in the last weeks |

**No "bought in past month" on the whole page:** this marketplace or department does not show it. Say so, leave Buyers and Revenue as "not shown", and judge the idea on Price and Room alone, with 🟡 as the best verdict.

## Narrowing an idea

When the user gave one idea and it is not 🟢, a narrower version often is ("dog car seat cover" is crowded, "dog car seat cover for trucks" may not be). One call gets what shoppers type after the idea:

```json
{
  "api": "amazon-scraper",
  "endpoint": "/search/autocomplete",
  "params": { "query": "dog car seat cover", "country": "US" }
}
```

Pick the 3 suggestions that name a different kind of the product (a size, a use, a material, who it is for), check each one as in "Checking an idea", and show the idea and its three narrower versions together in the ideas table.

## Finding the edge

A new seller wins by fixing what buyers dislike about the listings already there. Read it for the best idea from 3 of its top-10 listings: the ones with the most buyers that have 50 or more reviews and are the same kind of product as the idea (a plain squeaky ball says little about a motorised one). One call each, sent together:

```json
{
  "api": "amazon-scraper",
  "endpoint": "/products/details",
  "params": { "product": "B0HLKMK8HR", "country": "US" },
  "fields": ["asin", "title", "brand", "rating", "bought_past_month", "best_sellers_rank", "customers_say"]
}
```

`customers_say` is Amazon's own summary of the reviews, with aspects (durability, fit, value for money), each marked positive, mixed or negative with its number of mentions. Collect the aspects marked mixed or negative across the three listings, add their mentions, and keep the three with the most. Quote the sentence of the summary that names the problem.

Add the "weak but selling" listings from the search: a product that sells 300+ a month with a rating under 4.0 is one buyers want and are unhappy with.

## The report

Use this layout every time. Product names link to the product on Amazon. Prices carry the marketplace's currency symbol. Buyers and revenue always carry a `+`.

```markdown
# Amazon product research: Pet Supplies (US), 11 December 2026

**Best pick: interactive dog ball** 🟢 Worth testing
The top 10 listings have **20,600+ buyers a month** and make **at least \$402,000 a month**. Six sellers with under 100 reviews already sell 300+ a month.

## The ideas

| Idea | Verdict | Buyers a month | Revenue a month | Typical price | New sellers winning |
|---|---|---|---|---|---|
| interactive dog ball | 🟢 Worth testing | 20,600+ | \$402,000+ | \$20.49 | 6 |
| pet projector toy | 🟡 Maybe | 4,000+ | \$97,000+ | \$22.99 | 2 |
| automatic litter box | 🔴 Skip | 40,000+ | \$6,868,000+ | \$144.99 | 6 |

**Why:**
- **interactive dog ball**: passes all five checks. ⚠️ Electronics. ⚠️ Passing trend.
- **pet projector toy**: fails New sellers winning (2, needs 3). ⚠️ Electronics.
- **automatic litter box**: fails Price (\$144.99, needs \$20 to \$70) and Room (4 of 10, needs 5). ⚠️ Fragile or bulky.

## Who you are up against: interactive dog ball

| Listing | Price | Bought a month | Revenue a month | Reviews | Rating |
|---|---|---|---|---|---|
| [Foicuot Interactive Dog Ball Toy, 3 Modes](https://www.amazon.com/dp/B0HLKMK8HR) | \$24.49 | 7,000+ | \$171,000+ | 1,453 | 4.6 |
| [Lovkid Smart Interactive Dog Ball](https://www.amazon.com/dp/B0H4M1X38Y) | \$29.99 | 1,000+ | \$29,000+ | 0 | new |

**New sellers winning:** [Lovkid Smart Interactive Dog Ball](https://www.amazon.com/dp/B0H4M1X38Y) sells 1,000+ a month at \$29.99 with no reviews yet.

## Your edge

What buyers complain about in the top sellers:

- **Durability** (122 mentions, mixed): "customers report it is not durable at all".
- **Value for money** (54 mentions, mixed).
- **Weak but selling:** [Interactive Automatic-Moving Dog Toy Ball](https://www.amazon.com/dp/B0HFJM9339) sells 600+ a month with a 2.6 rating.

Make the one that fixes these, and say so in your first photo and title.

## Your numbers

At \$20.49, aim to have each unit made and shipped to Amazon for **\$6.80 or less**. Sellers split the price in three: a third for Amazon's fees, a third for the product, a third for you.

**Not checked here:** Amazon's exact fees for this size, your supplier's price, patents, and how sales move through the year. Check them before you order.

Next: say **"track the top 10 interactive dog ball listings every morning"** and I'll watch their prices and stock for you.

Calls left this month: 988 of 1,000.
```

**Best pick** names the best idea, its verdict, the top-10 buyers and revenue, and its strongest sign in one sentence (new sellers winning, room, or weak ratings). When no idea is 🟢 or 🟡, the line reads "**No idea passed.** The closest is ..." and the report still shows the tables, so the user sees why.

**The ideas table** lists every idea checked, best verdict first, then most new sellers winning, then most buyers. It keeps to these six columns, with the verdict second, so the whole table fits the chat without scrolling sideways. The **Why** list under it names, for each idea, the checks it fails with the number and what it needs, or "passes all five checks", followed by its flags.

**Who you are up against** lists the top 10 of the best idea in page order, in these six columns. Names are the brand and a few words of the title, under 45 characters. A listing with no "bought in past month" line shows "under 50" and no revenue. A listing with no reviews shows 0 and "new". The **New sellers winning** line under the table names up to three of them with their numbers; leave it out when there are none.

**Your edge** has up to three complaints and up to two "weak but selling" listings. When Amazon shows no "Customers say" for any of the three listings, write "Amazon shows no review summary for these listings yet" and keep the "weak but selling" lines.

**Your numbers** takes a third of the typical price, rounded down to ten cents.

**One idea checked** (and it was 🟢, so nothing was narrowed): the report leaves out the ideas table and opens with the verdict, the five checks in a table (Check, Needs, This idea, ✅ or ❌), then the same sections.

**The CSV** has one row per top-10 listing, for every idea: `idea,position,asin,title,price,bought_past_month,revenue,reviews,rating,link`. Write the report first and the CSV after it, so the report is never held up.

## When something is in the way

- **No Omkar Cloud tools in this chat.** The user connects Omkar Cloud once: Plugins (in Claude's sidebar) → Amazon Price Tracker by Omkar Cloud → Connect, and sign in with their Omkar Cloud account (new users can sign up there). There is no API key to paste. When the plugin is connected but the tools are still missing, the user clicks **+** in the chat, opens Plugins, then Connectors, and turns omkar-cloud on. A free account at https://www.omkar.cloud/tools/amazon-scraper?utm_source=claude-skill&utm_campaign=amazon-product-research includes 1,000 calls a month, enough for 100 research runs.
- **A list comes back empty.** The department path is wrong for this marketplace: read the paths with `/best-sellers/categories` and call again. When New Releases stays empty, pick the ideas from Best Sellers alone.
- **A search finds nothing, or fewer than 10 listings.** Say so for that idea, mark it 🔴 with "too few listings to judge", and go on with the others.
- **The user asks for exact sales, search volume or profit.** Amazon shows none of these. Say what the numbers here are: Amazon's own rounded "bought in past month" counts, and revenue worked out from them as a floor.
- **The plan's calls are used up.** Say so, with the renewal date from the reply, and point to https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=claude-skill&utm_campaign=amazon-product-research.
- **No files can be saved** (file creation is off for this account). Show the report in the chat and tell the user: "Turn on Code execution and file creation in Settings → Capabilities, and I'll save the report and the listings as files."
