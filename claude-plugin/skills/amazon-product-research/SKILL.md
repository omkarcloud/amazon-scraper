---
name: amazon-product-research
description: Find products worth selling on Amazon from live Amazon data. Takes a category ("find me a product to sell in pet supplies") or the user's own ideas ("is a dog car seat cover worth selling?"). Sifts Amazon's New Releases and Best Sellers for ten product ideas, judges each from page one of Amazon (prices, reviews, Amazon's own "bought in past month" numbers), then checks the three best in depth: a second search, page two, the brands and sellers, and what buyers complain about. Reports a ranked table with a sell, maybe or skip verdict, a best pick, two runners-up and the top 10 listings of every idea that passes. Use for Amazon FBA product research, private label ideas, niche validation, "what should I sell on Amazon" and "is this product worth selling". First asks which Amazon (recommending the user's own), then which numbers to judge by on it. 23 marketplaces. Runs on the Omkar Cloud connector: when its tools are missing, load this skill anyway and give its steps to connect.
---

# Amazon Product Research

Answers "which product should I sell on Amazon?" with numbers from Amazon itself, in three passes:

1. **Wide.** Read about 250 products on Amazon's New Releases and Best Sellers lists and pick ten product ideas.
2. **Screen.** One search per idea. The answer carries a `summary`: what the top 10 listings sell, the five checks Amazon sellers use to accept or drop an idea, and a verdict.
3. **Deep.** One `/niche` call for each of the three best ideas: a second search, page two, the brands and sellers behind the top 10, and what their buyers complain about.

Live data comes from the Omkar Cloud Amazon Scraper, through the `call_api` tool of the Omkar Cloud MCP server. The API does the counting and the judging: every number and verdict in the report is read from its answers. The sales numbers are Amazon's own "bought in past month" lines, the ones shown on the search page.

This skill needs no code and saves no files. The report is shown in the chat. When the user asks for a file, save the report as `amazon-product-research-<idea-or-category>-YYYY-MM-DD.md`.

## Steps

**First, ask which marketplace and which numbers**, as in "Asking the marketplace and the numbers". At most two questions, one after the other: the marketplace first, then the numbers for that marketplace.

**The user named a category** ("pet supplies", "kitchen"):

1. Find ten ideas, as in "Finding ideas in a category".
2. Screen each idea with the chosen numbers, as in "Screening an idea". Send the ten searches in two steps of five: five together, then the other five once those have answered.
3. Put the ideas in order: the best verdict first, then the most revenue a month. The first three are the finalists. Check each one as in "Checking a finalist", the three calls sent together.
4. Choose the best pick among the finalists, as in "Choosing the best pick".
5. Show the report, as in "The report". Every idea that passes all five checks (🟢) gets its own section with its top 10 listings, not only the finalists.

**The user gave several product ideas** (up to ten): screen them all, then steps 3 to 5. With two or three ideas, all of them are finalists.

**The user gave one idea** ("is a dog car seat cover worth selling?"): follow "Checking one idea".

**The user asks to check an idea in depth** after a report ("check beeswax bread bag in depth"): check it as in "Checking a finalist", one call with this chat's numbers, and show its section as a runner-up's.

**The user changes the numbers after a report** ("now with a price from 40"): screen the same ideas again with the new numbers, then steps 3 to 5. The lists are not read again.

**The user asks for another marketplace after a report** ("on Amazon US"): run the same research again on that marketplace, from the first step, without a question. Each marketplace has its own lists, so a category's lists are read again and ten ideas picked from them; the user's own ideas are screened again as given. This chat's numbers are worked out again for it, as in "Setting the numbers": the same choice (recommended, stricter, looser), with a lowest price decided for that marketplace, and the user's own numbers kept, a price turned into its currency.

**Nothing given:** ask for a category or a product idea.

Once the last open question is answered (the numbers, when both are asked: the marketplace answer alone starts nothing but the numbers question), find, check and report in the same turn, so that answer ends with the report. Send calls that do not depend on each other together, in one step: the report comes much sooner. One step holds five calls at most, because the API takes five calls a second and refuses the rest. A category run uses about 19 calls of the user's plan; one idea uses 6 or 7.

The marketplace comes from "Choosing the marketplace". Pass it as `country` on every call.

## Finding ideas in a category

Read what is selling in the category right now, in two steps.

**First step, four calls together:** the department's New Releases ranks 1 to 50 and 51 to 100, its Best Sellers ranks 1 to 50, and its list of subcategories.

```json
{
  "api": "amazon-scraper",
  "endpoint": "/best-sellers",
  "params": { "category": "kitchen", "list_type": "new_releases", "page": 1, "country": "US" },
  "fields": ["items.rank", "items.asin", "items.title", "items.price.amount", "items.rating.count"],
  "max_items": 50
}
```

The second call is the same with `"page": 2`, the third has `"list_type": "best_sellers"` and `"page": 1`. The fourth lists the subcategories:

```json
{
  "api": "amazon-scraper",
  "endpoint": "/best-sellers/categories",
  "params": { "category": "kitchen", "country": "US" },
  "max_items": 40
}
```

**Second step, two calls together:** the New Releases (page 1) of the two subcategories where a small seller has the best chance: many kinds of simple products, few big brands ("Kitchen Utensils & Gadgets" and "Storage & Organization" before "Small Appliances"). A subcategory's `path` from the list goes into `category`.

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

For another department or another marketplace, read the paths with `/best-sellers/categories` (no `category` lists the departments) and use the one that fits. When the user names a subcategory ("dog toys"), find its path the same way and read its lists and the lists of two of its own subcategories.

Pick **ten ideas** from the lists:

- An idea is a **type of product**, written as the 2 to 4 words a shopper types into Amazon: "interactive dog ball", "cat water fountain". Brand names stay out of it.
- Favour a type that shows up several times in New Releases from different sellers with few reviews: shoppers are buying it and nobody owns it yet.
- Favour types a small seller can make and ship: simple, small, light, sold all year.
- Set the numbers first ("Setting the numbers"), then pick types whose prices on the lists sit inside the price range the checks will use, its lowest price included: an idea outside it can only fail.
- In a category of big or expensive things (furniture, appliances), "small and light" gives way to "simple to make and to ship in one box".
- Pass over food, medicine and supplements (unless that is the category the user named), products of a big brand, Amazon's own devices, gift cards, books and media, and anything with a licensed character.
- Keep the ten different from each other, and take at least two from each subcategory list.

Count the products read on the lists: the number of items each `/best-sellers` call returned, added up. The `/best-sellers/categories` call returns subcategories, not products, so it adds nothing: three department lists and two subcategory lists of 50 make 250. The report states this number.

## Asking the marketplace and the numbers

Before the first call, ask what is not known yet, **one question at a time**:

1. **The marketplace first** (see "Choosing the marketplace"), alone, and wait for the answer.
2. **Then the numbers** (see "Choosing the numbers"), made for the marketplace the user chose: its currency, its buyer numbers and the lowest price you decided for it.

Ask each with the chat's question tool when there is one, so the options show as buttons to click; otherwise write the question with its options as a short numbered list, and wait for the answer. When the marketplace is already known, ask only the numbers. When the numbers are already known, ask only the marketplace.

### Choosing the marketplace

Take the first of these that applies:

1. **The user names it** ("on Amazon UK" is `GB`, "amazon.de" is `DE`, "to sell in India" is `IN`): use it, no question.
2. **This chat, or what you know about the user, says where they sell** ("I sell on amazon.co.uk", an earlier run in this chat): use it, no question.
3. **Otherwise ask**, with a recommended option made for this user:

   - **Recommended: the user's own country's Amazon**, when Amazon has a marketplace there (the 23 marketplaces under `country`). Tell it from what you know about the user: their location, the language they write in, a currency or a city they mention. Say why in a few words: "Amazon India (Recommended): you're in India, prices in ₹."
   - **Amazon US**, when it is not the recommended one: "The biggest marketplace; many sellers outside the US sell here too."
   - **One more that fits the user:** the neighbouring big one (Amazon UK for a user in Ireland, Amazon Germany for a user in Austria, Amazon UAE for a user in Oman or Qatar), or, when nothing fits better, Amazon UK (Amazon Germany for a user in the UK).
   - **Another marketplace:** "Name it, for example amazon.co.jp."

   When the user's country has no Amazon marketplace, Amazon US is the recommended one, followed by the one more that fits the user. When you know nothing about where they are, Amazon US is the recommended one, followed by Amazon UK and Amazon Germany. The question is short: "Which Amazon do you want to sell on?"

### Choosing the numbers

The numbers question comes after the marketplace is known, and names the category or idea and that marketplace: "Which numbers should I judge kitchen ideas on Amazon India by?" Offer four options, the recommended one first. Each option says in one line what it means, with that marketplace's currency, its own buyer numbers and the lowest price you decided for it, with a few words on why (see "Setting the numbers").

1. **The set for this kind of product (Recommended).** On Amazon India: "Everyday products (Recommended): 1,500+ buyers a month in the top 10, a typical price of ₹800 or more (under that, Amazon India's fees leave little on kitchen items), at least 5 of the top 10 under 500 reviews." On Amazon US the same option reads 3,000+ buyers and \$20 or more.
2. **Stricter.** The same set with `top_10_buyers` doubled, `many_reviews` at about 60% and `new_sellers:5`: "Fewer ideas pass; the ones that do are safer bets."
3. **Looser.** The same set with `top_10_buyers` halved, `many_reviews` doubled and `new_sellers:2`: "More ideas pass; good for a first small test."
4. **My own numbers.** "Tell me a price range, buyers a month or a review limit." When the user picks it, ask for the numbers in one short line, then go on.

When the kind is unclear (an air fryer can be everyday or big), make option 2 the other kind's set instead of Stricter, and say which kind each one is.

**Do not ask** a question when:

- the user's message already gives its answer: numbers ("price over 50 dollars") go into the recommended set, a marketplace is used as named;
- the user says to go ahead without questions ("just run it", "you choose"): use the marketplace already known, or else the recommended one, and the recommended set;
- the run is scheduled, or nobody is there to answer: the same;
- this chat already has an answer: keep it, unless the user changes it. Numbers kept for another marketplace are worked out again for it.

**The report** names the marketplace in its title, as in the example. Above its "Calls left" line it offers the same run on one other marketplace that fits the user: "These numbers are for Amazon India. Say 'on Amazon US' and I'll run the same research there."

## Setting the numbers

Each idea goes through five checks. What counts as enough buyers or a good price depends on what is sold: a desk sells a few hundred a month at \$150, a pack of vitamins tens of thousands at \$17. So the numbers for this run are set **before the first search**: from the user's answer to the numbers question, or from the recommended set when that question was not asked, and pass them as `rules` on every `/search` and `/niche` call that judges an idea.

**1. Find the kind of product**, from the category's lists or from the user's idea. These sets come from live US searches:

| Kind | `rules` |
|---|---|
| **Everyday things:** kitchen, home, pets, garden, toys, crafts, hand tools, office | `top_10_buyers:3000,price_from:20,many_reviews:500,selling:300,few_reviews:100` |
| **Bought again and again:** supplements, groceries, skin and hair care, cleaning | `top_10_buyers:10000,price_from:12,many_reviews:1000,selling:500,few_reviews:200` |
| **Gadgets:** phone, computer, car and camera accessories, small electronics | `top_10_buyers:5000,price_from:15,many_reviews:1000,selling:300,few_reviews:200` |
| **Worn:** clothes, shoes, bags, jewellery | `top_10_buyers:3000,price_from:15,many_reviews:1000,selling:100,few_reviews:200` |
| **Big or expensive:** furniture, appliances, fitness machines, most things over \$100 | `top_10_buyers:1000,price_from:60,many_reviews:500,selling:100,few_reviews:100` |
| **For work and trade:** shop, warehouse, restaurant and salon equipment | `top_10_buyers:1000,price_from:30,many_reviews:500,selling:50,few_reviews:100,new_sellers:2` |

A product that sells fewer units gathers reviews more slowly, so its review limit is not higher than the everyday one. Adjust a set when the product clearly calls for it (a sticker pack sells at \$8, a sauna at \$2,500), and say so in the report. On a marketplace other than the US, halve `top_10_buyers` and `selling` (`selling` stays at 50 or more, because Amazon shows nothing under 50).

**The lowest price is yours to decide.** The `price_from` in a set is a starting point for Amazon US, not a rule. For each run, decide the lowest typical price yourself: the price under which a small seller keeps too little after Amazon's fees, shipping to Amazon and the product's cost, on this marketplace and for this kind of product. Weigh:

- the marketplace: its fees and what its shoppers pay (prices on Amazon India or Amazon Mexico sit well below Amazon US for the same thing, and the price is written in its currency: `price_from:800` on Amazon India, never the dollar number);
- the kind of product: small and light things can sell lower; big, heavy or fragile ones need more to pay for shipping and storage;
- the category: what this kind of product usually sells for on that marketplace.

Write it as a round figure, decide it before the first search, and keep it for the whole run. Never move it after seeing an answer to make an idea pass or fail. The user's own price always wins. In the question's options and in the five checks, give the price with a few words on why: "a typical price of ₹800 or more (under that, Amazon India's fees leave little on kitchen items)".

**2. Put the user's own numbers in.** They always win over the set, and a check the user did not mention keeps the set's number. A price goes in the marketplace's currency: one the user gave in another currency ("over 50 dollars" on Amazon India, or a dollar price kept from a run on Amazon US) is turned into it as a round figure, and the report says so.

| The user says | `rules` |
|---|---|
| "price between 30 and 80" | `price_from:30,price_to:80` |
| "over \$50" | `price_from:50` |
| "under \$40" | `price_to:40` |
| "from \$5 to \$25" | `price_from:5,price_to:25` |
| "at least 5,000 sales a month" | `top_10_buyers:5000` |
| "competitors with less than 200 reviews" | `many_reviews:200` |
| "at least 5 new sellers" | `new_sellers:5` |
| "no seller with more than 30% of sales" | `top_revenue_share:0.3` |
| "ignore the reviews" | `top_10_under_many_reviews:0` |

**There is no highest price.** Send `price_to` only when the user gives one. A highest price alone keeps the lowest price you decided, because under it Amazon's fees leave little: "under \$40" judges \$20 to \$40. When the highest is at or under that lowest price ("under \$15"), send `price_from:0` with it, so there is no lowest price: the API refuses a `price_to` that is not above `price_from`. Otherwise go under the lowest price you decided only when the user names a lower start. Write numbers plainly, without thousands separators: `top_10_buyers:10000`.

**3. Keep one set for the whole run.** Every idea, every finalist and every second search is judged by the same numbers, so the ideas can be compared. Never change them after seeing an answer to make an idea pass or fail. The one exception: when the user's own list mixes kinds (a desk and a lip balm), each idea gets the set of its kind, and the report shows each set.

The price a check looks at is the typical price of the top 10. The `min_price` and `max_price` filters of `/search` stay out of it: they hide listings the idea competes with.

## Screening an idea

One search per idea, asking only for the summary:

```json
{
  "api": "amazon-scraper",
  "endpoint": "/search",
  "params": {
    "query": "rolling knife sharpener",
    "country": "US",
    "rules": "top_10_buyers:3000,price_from:20,many_reviews:500,selling:300,few_reviews:100"
  },
  "fields": [
    "summary.verdict", "summary.fails", "summary.note", "summary.target_cost",
    "summary.listings_read", "summary.top_10",
    "summary.selling_with_few_reviews", "summary.selling_with_low_rating",
    "summary.rules"
  ]
}
```

What the summary holds:

| Field | What it is |
|---|---|
| `verdict` | `worth_testing` (🟢 Worth testing), `maybe` (🟡 Maybe) or `skip` (🔴 Skip) |
| `fails` | The checks the idea fails, each with its number and what it needs. Empty when it passes all five |
| `top_10.bought_past_month` | Buyers a month: Amazon's "bought in past month" lines of the top 10 listings, added up |
| `top_10.revenue_past_month` | Revenue a month: price times buyers, over the top 10 |
| `top_10.median_price` | The typical price |
| `top_10.under_500_reviews` | How many of the top 10 have fewer than 500 reviews, whatever `many_reviews` is. The Room check's own count is in `fails` |
| `top_10.top_revenue_share` | The share of the top-10 revenue that the biggest listing takes |
| `top_10.listings` | The top 10 in page order: `asin`, `title`, `link`, `price`, `bought_past_month`, `revenue_past_month`, `reviews`, `rating` |
| `selling_with_few_reviews` | New sellers winning: listings on the page with `selling` or more bought and under `few_reviews` reviews. `count`, and up to ten `listings` |
| `selling_with_low_rating` | Weak but selling: listings with `selling` or more bought and a rating under 4.0 |
| `target_cost` | A third of the typical price: what each unit may cost made and shipped to Amazon |
| `listings_read` | Results on the page, sponsored ones included |
| `rules` | The numbers the idea was judged by, yours and the defaults: `top_10_buyers`, `price_from` and `price_to`, `top_10_under_many_reviews`, `new_sellers` with `selling` and `few_reviews`, `top_revenue_share` |
| `note` | Set when the page cannot be judged in full (too few listings, or no "bought" line on this marketplace) |

The top 10 are the first ten listings that are not sponsored and have a price, with the colours and sizes of one product counted once.

Amazon rounds "bought in past month" down and shows nothing under 50, so buyers and revenue are floors: write them with a `+` and say "at least". Revenue is written rounded down to the thousand.

**The five checks** behind the verdict:

| Check | Passes when | What it tells |
|---|---|---|
| Demand | The top 10 have `top_10_buyers` or more buyers a month | Enough people buy this |
| Price | The typical price is `price_from` or more (and not over `price_to`, when the user set one) | Under it the fees leave little |
| Room | `top_10_under_many_reviews` (5) or more of the top 10 have under `many_reviews` reviews | Page one is not locked up by old listings |
| New sellers winning | `new_sellers` or more listings with under `few_reviews` reviews sell `selling` or more a month | Sellers who started lately already sell |
| Spread | The biggest share is `top_revenue_share` (50%) or less | Sales are shared; one listing does not own the idea |

All five pass: 🟢. Four pass, Demand among them: 🟡. Anything else: 🔴.

**Flags.** Add a ⚠️ flag for each of these that applies to the idea. A flag does not change the verdict; it tells the user what to look at before spending money.

| Flag | When |
|---|---|
| ⚠️ Needs approval | Supplements, medicine, skin and beauty products, baby products, food, batteries |
| ⚠️ Seasonal | Sold for one season or one holiday |
| ⚠️ Fragile or bulky | Glass, ceramic, or large and heavy: costly to ship and to store. In a run on big or expensive things, only for glass, ceramic or the very largest |
| ⚠️ Electronics | Has a motor, a battery or a screen: more returns and more that can break |
| ⚠️ Licensed | Characters, teams or logos that belong to someone |
| ⚠️ Passing trend | A toy or gadget that took off in the last weeks |
| ⚠️ Price war | The top 10 prices sit within a few dollars of each other |
| ⚠️ Mixed page | Fewer than 6 of the top 10 titles are this kind of product: the numbers belong partly to other products |
| ⚠️ Big brand | Finalists only: a brand every shopper knows (Shark, Purina, Nike) is in the top 10, or one brand holds 4 or more of its places |

## Checking a finalist

One call per finalist, the three sent together. `products` is the ten ASINs of the finalist's `summary.top_10.listings`, `verdict` is its `summary.verdict`, and `second_query` is the next most common way a shopper would type the idea ("knife sharpener roller" for "rolling knife sharpener").

```json
{
  "api": "amazon-scraper",
  "endpoint": "/niche",
  "params": {
    "query": "rolling knife sharpener",
    "second_query": "knife sharpener roller",
    "products": "B0CGGVHBQG,B0DVB2VDF2,B0CSJTK8KL,B0HKMFWDZF,B0HKM7G86X,B0CHLKHK9L,B09FWWDFF9,B08JYKN185,B0CRDK541R,B0HHLRBTKN",
    "verdict": "worth_testing",
    "country": "US",
    "rules": "top_10_buyers:3000,price_from:20,many_reviews:500,selling:300,few_reviews:100"
  }
}
```

It reads the ten product pages, page two of the search and the second search at once, and takes about 10 seconds. What it answers:

| Field | What it is |
|---|---|
| `top_10` | One row per listing, in the order given: `brand`, `seller`, `is_sold_by_amazon`, `photos`, and the product page's own `price`, `bought_past_month`, `reviews`, `rating`. A page that could not be read is a row with `error` |
| `brands` | `count` of different brands in the top 10, the `top` brand with its number of `listings`, and how many listings are `unbranded` |
| `sold_by_amazon` | How many of the top 10 Amazon sells itself |
| `thin_listings` | Listings with 4 photos or fewer: `count` and `asins`. A thin listing is one a better listing can pass |
| `complaints` | What buyers are mixed or negative about, from Amazon's "Customers say", added up over the top 10, most mentioned first: `name`, `sentiment`, `mentions`, `listings` |
| `review_summaries` | Amazon's own summary of the reviews for the three listings with the most buyers: the sentences to quote a complaint from |
| `page_two` | `selling_with_few_reviews` and `selling_with_low_rating` of page two, and its `listings_read` |
| `second_search` | The `summary` of the second search (without its listings): its own totals, `verdict` and `fails` |
| `holds` | `true` when the second search judges the idea as well as the first, or better |
| `listings_read` | Results read by this call's searches |

## Choosing the best pick

Order the finalists by:

1. the verdict of the screening;
2. whether the idea holds on the second search;
3. revenue a month.

A finalist with ⚠️ Mixed page or ⚠️ Seasonal goes after the others: a seasonal product is a poor first product. The first is the **best pick**; the other two are the **runners-up**.

## Checking one idea

1. After the questions (the marketplace, then the numbers), **two calls together:** the idea's search, as in "Screening an idea", and what shoppers type after it:

   ```json
   {
     "api": "amazon-scraper",
     "endpoint": "/search/autocomplete",
     "params": { "query": "dog car seat cover", "country": "US" }
   }
   ```

2. **Screen three narrower versions**, sent together: the 3 suggestions that name a different kind of the product (a size, a use, a material, who it is for). A narrower version often has room where the plain idea is crowded.
3. **Check the idea as a finalist.** When the idea is not 🟢 and a narrower version has a better verdict, check that version too, in the same step.
4. **Report** with the ideas table (the idea and its three narrower versions), the idea in full, the better narrower version as a runner-up, and a section for any other version that passes all five checks.

## The report

Show the report in the chat, in full. Use this layout every time. Product names link to the product on Amazon. Prices carry the marketplace's currency symbol. Buyers and revenue always carry a `+`.

```markdown
# Amazon product research: Kitchen & Dining (US), 12 December 2026

**Best pick: titanium cutting board** 🟢 Worth testing
The top 10 listings have **44,000+ buyers a month** and make **at least \$2,209,000 a month**. Five sellers with under 100 reviews already sell 300+ a month, no brand holds more than one of the top 10 places, and the idea holds on a second search.

**Runners-up:** rolling knife sharpener 🟢 and pot lid and spoon holder 🟢.

**What I went through:** 250 products on Amazon's lists → 10 ideas → 480 listings on page one → 3 finalists checked again on a second search and page two (768 listings in all).

## The ideas

| Idea | Verdict | Buyers a month | Revenue a month | Typical price | New sellers winning |
|---|---|---|---|---|---|
| titanium cutting board | 🟢 Worth testing | 44,000+ | \$2,209,000+ | \$57.99 | 5 |
| rolling knife sharpener | 🟢 Worth testing | 40,850+ | \$3,060,000+ | \$49.99 | 9 |
| pot lid and spoon holder | 🟢 Worth testing | 39,100+ | \$529,000+ | \$22.99 | 16 |
| beeswax bread bag | 🟢 Worth testing | 25,000+ | \$487,000+ | \$26.49 | 6 |
| sourdough starter kit | 🟡 Maybe | 39,000+ | \$1,561,000+ | \$35.64 | 6 |
| electric salt and pepper grinder | 🔴 Skip | 116,200+ | \$3,717,000+ | \$29.99 | 2 |

**The five checks** every idea goes through, with numbers for everyday kitchen products:

1. **Demand:** the top 10 listings have 3,000+ buyers a month.
2. **Price:** the typical price is \$20 or more (under that, Amazon's fees leave little on kitchen items).
3. **Room:** 5 or more of the top 10 have under 500 reviews.
4. **New sellers winning:** 3 or more listings with under 100 reviews sell 300+ a month.
5. **Spread:** no listing takes more than half of the top-10 revenue.

Passes all five: 🟢. Passes four, Demand among them: 🟡. Anything else: 🔴.
Want other numbers? Just say so, for example: "price between 30 and 80, at least 5,000 buyers".

**Why each idea got its verdict:**
- **titanium cutting board**: passes all five checks. ⚠️ Passing trend.
- **rolling knife sharpener**: passes all five checks, but is weaker on the second search. ⚠️ Big brand.
- **pot lid and spoon holder**: passes all five checks, but is weaker on the second search.
- **beeswax bread bag**: passes all five checks.
- **sourdough starter kit**: fails Room (2 of 10 under 500 reviews, needs 5). ⚠️ Fragile or bulky.
- **electric salt and pepper grinder**: fails Room (3 of 10 under 500 reviews, needs 5) and New sellers winning (2, needs 3). ⚠️ Electronics.

## 1. titanium cutting board 🟢 Worth testing

### Who you are up against

| Listing | Price | Bought a month | Revenue a month | Reviews | Rating |
|---|---|---|---|---|---|
| [Sumzzz Titanium Board, Double Sided](https://www.amazon.com/dp/B0DQG2VHKJ) | \$27.98 | 20,000+ | \$559,000+ | 8,490 | 4.4 |
| [sufkodu Titanium Board 3-Piece Set](https://www.amazon.com/dp/B0HFN5JCRH) | \$59.99 | 6,000+ | \$359,000+ | 14 | 5.0 |

- **New sellers winning:** 5 on page one, 6 more on page two, 7 on the second search. [HEIAT Titanium Boards Set of 3](https://www.amazon.com/dp/B0HQSSTW3S) sells 8,000+ a month at \$79.99 with 21 reviews; [sufkodu Titanium Board 3-Piece Set](https://www.amazon.com/dp/B0HFN5JCRH) sells 6,000+ at \$59.99 with 14 reviews.
- **Brands:** 9 different brands hold the top 10, and no brand has more than one place. 1 listing is unbranded.
- **Amazon:** sells none of the top 10 itself.
- **Easy to beat:** 2 of the top 10 show 4 photos or fewer.
- **Second search** ("titanium chopping board"): 51,000+ buyers a month, 🟢. The idea holds.

### Your edge

What buyers complain about in the top sellers:

- **Scratch resistance** (549 mentions on 5 listings, negative): "customers report it scratches terribly".
- **Value for money** (467 mentions on 2 listings, mixed): "others say it is not worth the money".
- **Material** (378 mentions on 2 listings, mixed): "others claim it is not and only titanium on one side".
- **Weak but selling:** [Tibo Titanium Board with Handle](https://www.amazon.com/dp/B0HFGQ34LN) sells 3,000+ a month with a 3.9 rating.

Make the one that fixes these, and say so in your first photo and title.

### Your numbers

At \$57.99, aim to have each unit made and shipped to Amazon for **\$19.30 or less**. Sellers split the price in three: a third for Amazon's fees, a third for the product, a third for you.

## 2. rolling knife sharpener 🟢 Worth testing

| Listing | Price | Bought a month | Revenue a month | Reviews | Rating |
|---|---|---|---|---|---|
| [AIERLIAN Rolling Knife Sharpener Kit](https://www.amazon.com/dp/B0CRDK541R) | \$49.99 | 20,000+ | \$999,000+ | 2,284 | 4.4 |
| [Tumbler Original Rolling Sharpener](https://www.amazon.com/dp/B0CGGVHBQG) | \$109.65 | 10,000+ | \$1,096,000+ | 3,325 | 4.4 |

- **Numbers:** 40,850+ buyers a month, at least \$3,060,000 a month, typical price \$49.99.
- **New sellers winning:** 9 on page one, 3 more on page two, 9 on the second search. [Rolling Sharpener Kit with Leather Strop](https://www.amazon.com/dp/B0HKMFWDZF) sells 1,000+ a month at \$26.99 with 13 reviews.
- **Brands:** 9 different brands hold the top 10. Work Sharp has the most places, 2. **Amazon:** sells none of them.
- **Second search** ("knife sharpener roller"): 41,400+ buyers a month, 🟡. The idea is weaker on this search.
- **Your edge:** magnetic support (96 mentions, mixed): "others report it is not strong enough and the pads are poorly glued".
- **Your numbers:** at \$49.99, made and shipped for \$16.60 or less.

## 3. pot lid and spoon holder 🟢 Worth testing

(the same as section 2: the table, then the six lines)

## 4. beeswax bread bag 🟢 Worth testing

| Listing | Price | Bought a month | Revenue a month | Reviews | Rating |
|---|---|---|---|---|---|
| [2 Pack Beeswax Bread Bags for Sourdough](https://www.amazon.com/dp/B0F1CQLJS5) | \$21.89 | 10,000+ | \$218,000+ | 1,559 | 4.3 |
| [2 Pack XL Beeswax Bread Bags, Zipper](https://www.amazon.com/dp/B0HJ9RX7RW) | \$27.99 | 100+ | \$2,000+ | 24 | 5.0 |
| [2-Pack Bread Bags with Viewing Window](https://www.amazon.com/dp/B0H6R6C6XD) | \$19.95 | under 50 | – | 0 | new |

- **Numbers:** 25,000+ buyers a month, at least \$487,000 a month, typical price \$26.49.
- **New sellers winning:** 6 on page one. [Beeswax Bread Bags 17"×13" 2PC XL](https://www.amazon.com/dp/B0HGL6KX11) sells 2,000+ a month at \$32.90 with 48 reviews.
- **Weak but selling:** [Lorine Beeswax Lining Bread Bags](https://www.amazon.com/dp/B0GDFK7NQT) sells 800+ a month with a 3.8 rating.
- **Your numbers:** at \$26.49, made and shipped for \$8.80 or less.

Page one only. Say "check beeswax bread bag in depth" for the brands, a second search and what buyers complain about.

**Not checked here:** Amazon's exact fees for these sizes, your supplier's price, patents, and how sales move through the year. Check them before you order.

Next: say **"track the top 10 titanium cutting board listings every morning"** and I'll watch their prices and stock for you.

These numbers are for Amazon US. Say "on Amazon UK" and I'll run the same research there.

Calls left this month: 981 of 1,000.
```

**Best pick** names the best pick, its verdict, the top-10 buyers and revenue, and its strongest signs in one sentence (new sellers winning, room, weak ratings, no brand owning the page, holding on the second search). When no finalist is 🟢 or 🟡, the line reads "**No idea passed.** The closest is ..." and the report still shows everything, so the user sees why.

**What I went through** states the real counts of this run: products read on the lists, ideas screened, listings on page one (the ten `summary.listings_read` added up), and listings in all (that plus the `listings_read` of every `/niche` answer).

**The ideas table** lists every idea screened: the three finalists first, in their final order, then the others by best verdict, then most revenue a month. It keeps to these six columns, with the verdict second, so the whole table fits the chat without scrolling sideways. "New sellers winning" is `selling_with_few_reviews.count`.

**The five checks** come under the table and before the reasons, in every report, so the user knows what "passes all five checks" means. Keep the wording of the example, with the numbers from `summary.rules` and the marketplace's currency.

- The first line names the numbers chosen: "with the recommended numbers for furniture", "with the stricter numbers for supplements".
- A number the user set is marked: "**Price:** the typical price is \$30 to \$80 (your number)." A set you adjusted, and the lowest price you decided, get a few words on why.
- With a `price_to`, the Price line gives the range; without one it reads "or more".
- A check the user switched off reads "**Room:** not checked, as you asked."

**Why each idea got its verdict** has one short line per idea: its `fails`, or "passes all five checks", followed by its flags.

**Every section starts with the idea's top 10 listings:** its `summary.top_10.listings` in page order, all ten, in these six columns (in the best pick's section under "Who you are up against"). Names are the brand (from the `/niche` row with the same ASIN, for a finalist) and a few words of the title, under 45 characters; with no `/niche` row, a few words of the title that tell the listings apart. A listing with no "bought in past month" line shows "under 50" and no revenue. A listing with no reviews shows 0 and "new". Under the best pick's table come the five lines of the deep check:

- **New sellers winning:** the three counts (`summary.selling_with_few_reviews`, `page_two.selling_with_few_reviews`, `second_search.selling_with_few_reviews`), then up to three of those listings by name, the ones with the most buyers.
- **Brands**, **Amazon**, **Easy to beat:** from `brands`, `sold_by_amazon` and `thin_listings`. A line with nothing to say is left out ("Easy to beat" when no listing is thin).
- **Second search:** its wording, its buyers a month and its verdict. "The idea holds." when `holds` is true, "The idea is weaker on this search." when it is false.

**Your edge** has up to three `complaints`, each with a sentence quoted from `review_summaries`, and up to two "weak but selling" listings (`selling_with_low_rating` of page one and page two). Leave out a complaint that comes only from a listing of another kind of product. When `complaints` is empty, write "Amazon shows no review summary for these listings yet" and keep the "weak but selling" lines.

**Your numbers** uses `summary.target_cost`.

**A runner-up's section** is the table, then the six lines of the example.

**Every other idea that passes all five checks** (🟢) gets a section after the runners-up, in the order of the ideas table: the table, then **Numbers**, **New sellers winning** (page one only: the count and up to three listings by name, the ones with the most buyers), **Weak but selling** when page one has one, and **Your numbers**, then the line "Page one only. Say "check <idea> in depth" for the brands, a second search and what buyers complain about." Its screening answer holds all of this: no more calls.

## When something is in the way

- **No Omkar Cloud tools in this chat.** Answer with the steps to connect and the offer to run the research right after; keep verdicts and numbers for when Amazon's data is there, since anything said without it is a guess. The user connects Omkar Cloud once: Plugins (in Claude's sidebar) → Amazon Price Tracker by Omkar Cloud → Connect, and sign in with their Omkar Cloud account (new users can sign up there). There is no API key to paste. When the plugin is connected but the tools are still missing, the user clicks **+** in the chat, opens Plugins, then Connectors, and turns omkar-cloud on. A free account at https://www.omkar.cloud/tools/amazon-scraper?utm_source=claude-skill&utm_campaign=amazon-product-research includes 1,000 calls a month, enough for about 50 research runs.
- **A list comes back empty.** The path is wrong for this marketplace: read the paths with `/best-sellers/categories` and call again. When New Releases stays empty, pick the ideas from Best Sellers alone.
- **A search answer has no `summary`**, or `/niche` is refused as an unknown endpoint. Send the call once more. If it is still so, tell the user that the Amazon data service did not answer in full, and show what was read.
- **"Rate limit reached".** The call was refused and not charged. Send the refused calls again, five at most together, and go on without mentioning it in the report.
- **`rules` is refused as an unknown parameter.** The service is being updated. Run without it, so on the everyday numbers, and say in the report, above the five checks: "These are the everyday numbers: your own could not be applied this time."
- **A `summary` has a `note`.** Say what it says for that idea (too few listings to judge; or no "bought" line on this marketplace, where the verdict rests on price and room), and go on with the others.
- **A `/niche` block has an `error`.** Leave its line out of the report and say which part could not be read.
- **The user wants it fast, or has under 25 calls left:** read the department's New Releases and Best Sellers (page 1 of each), screen five ideas, and check one finalist: 8 calls. Say that this was the short run.
- **The user asks for exact sales, search volume or profit.** Amazon shows none of these. Say what the numbers here are: Amazon's own rounded "bought in past month" counts, and revenue worked out from them as a floor.
- **The plan's calls are used up.** Say so, with the renewal date from the reply, and point to https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=claude-skill&utm_campaign=amazon-product-research.
