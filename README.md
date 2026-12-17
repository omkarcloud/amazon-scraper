# 🛒 Amazon Scraper

- 🏆 Claude found a cutting board with 21 reviews that sold 9,000+ last month. [Watch how (7 min)](https://www.youtube.com/watch?v=dV1s5_iOdIs)
- 📉 Claude checks your Amazon prices every morning. [Watch (5 min)](https://www.youtube.com/watch?v=QFvV2sbtgIw)
- ⚡ Free Claude skills. [Install in 1 minute](#-install-the-claude-skills-free-1-minute).
- 🔓 Plus a free, open-source Amazon scraper. [Jump to the code](#-unlimited-free-amazon-data--get-it-in-60-seconds).

## 🏆 Find Winning Products to Sell on Amazon with Claude

[![How to Find Winning Products to Sell on Amazon with Claude AI (video)](https://raw.githubusercontent.com/omkarcloud/amazon-scraper/master/amazon-product-research-video.jpg)](https://www.youtube.com/watch?v=dV1s5_iOdIs)

Ask Claude:

```
Find me a product to sell on Amazon in kitchen.
```

About two minutes later, you get 10 ideas scored from Amazon's real sales. From the video (5 of the 10):

| Idea | Verdict | Buyers a month | Revenue a month | Typical price | New sellers winning |
|---|---|---|---|---|---|
| Rolling knife sharpener | 🟢 Worth testing | 50,300+ | $3,656,000+ | $54.99 | 8 |
| Titanium cutting board | 🟢 Worth testing | 63,400+ | $3,015,000+ | $57.99 | 7 |
| Sourdough starter kit | 🟢 Worth testing | 36,100+ | $1,567,000+ | $38.98 | 6 |
| Cordless heated lunch box | 🟡 Maybe | 17,500+ | $1,277,000+ | $63.97 | 11 |
| Electric salt and pepper grinder | 🔴 Skip | 124,600+ | $4,079,000+ | $30.99 | 2 |

*"New sellers winning" = listings with under 100 reviews that sell 300+ a month.*

- ✅ **5 seller checks:** enough buyers, a price of $20 or more, room on page one, new sellers winning, sales spread across sellers.
- 🎚️ **Numbers that fit your product:** Claude suggests them, or you set your own ("price between 30 and 80").
- 🔬 **A deep check of the best 3:** the listings to beat, what their buyers complain about, the unit cost to aim for.
- 🌍 **23 Amazon marketplaces.** Sales numbers are Amazon's own "bought in past month" counts.

## ⚡ Install the Claude Skills (Free, 1 Minute)

**Claude app:**

1. Open **Plugins → Add → Add marketplace**, type `omkarcloud/amazon-scraper`, pick it, and click **Sync**.
2. Open **Amazon Price Tracker by Omkar Cloud** (it holds both skills), add it, and click **Connect**.
3. Sign up with Google and click **Allow**. Free: 1,000 calls a month, no credit card.

**Claude Code:**

```bash
claude plugin marketplace add omkarcloud/amazon-scraper
claude plugin install amazon-scraper@omkarcloud
claude mcp login plugin:amazon-scraper:omkar-cloud
```

Then open a new chat and ask:

```
Find me a product to sell on Amazon in pet supplies.
```

```
Is a dog car seat cover worth selling on Amazon?
```

**Cost:** a report uses about 20 calls, a price check 1 call per product. The free plan covers about 50 reports, or 30 products checked every day. [See plans](https://www.omkar.cloud/tools/amazon-scraper/pricing?utm_source=github&utm_medium=readme&utm_campaign=amazon-scraper&utm_content=claude-skills-pricing)

⭐ Did Claude find you a good product? [Star this repo](https://github.com/omkarcloud/amazon-scraper) so other sellers find it too.

## 📉 Track Amazon Prices Every Morning with Claude

[![Claude Checks My Amazon Prices Every Morning (video)](https://raw.githubusercontent.com/omkarcloud/amazon-scraper/master/amazon-price-tracker-video.jpg)](https://www.youtube.com/watch?v=QFvV2sbtgIw)

Same plugin. Ask Claude:

```
Find the 10 best-selling robot vacuums on Amazon and track their prices.
```

```
Run this every morning at 8.
```

Every morning you see what went down, what went up and what stayed the same. From the video (3 of the 10):

| Product | Was | Now | Change |
|---|---|---|---|
| Shark AV2501S AI Ultra | $399.99 | $422.53 | 🔴 +$22.54 (+6%) |
| Tikom G8000 Max | $108.20 | $129.99 | 🔴 +$21.79 (+20%) |
| iRobot Roomba 105 | $237.48 | $237.48 | ⚪ Same |

It also tells you about stock, Buy Box and deal changes, and when a price hits your target:

```
Tell me when the Roomba goes under 220 dollars.
```

## 🚀 Unlimited Free Amazon Data — Get It in 60 Seconds

Amazon Scraper is also a **free and open-source** scraper that gets you **unlimited** detailed Amazon data on your own machine.

1️⃣ Clone and install:
```bash
git clone https://github.com/omkarcloud/amazon-scraper
cd amazon-scraper
python -m pip install -r requirements.txt
```

2️⃣ Start the API:
```bash
python run.py
```

3️⃣ Get your first data:
```bash
curl "http://localhost:8000/products/details?product=B07QSFHT27"
```

```json
{
  "asin": "B07QSFHT27",
  "title": "PAVOI 14K Gold Plated Crystal Solitaire 1.5 Carat (7.3mm) Cubic Zirconia Dainty Choker Necklace | Gold Necklaces for Women",
  "link": "https://www.amazon.com/dp/B07QSFHT27",
  "price": { "amount": 13.45, "currency": "USD", "list_price": null },
  "availability": { "text": "In Stock", "is_in_stock": true, "quantity_left": null },
  "buybox": {
    "seller": { "name": "PAVOI Jewelry", "id": "A1H1EU8178QTRH", "link": "https://www.amazon.com/sp?seller=A1H1EU8178QTRH" }
  },
  "rating": { "average": 4.4, "count": 18151 },
  "bought_past_month": 3000,
  "best_sellers_rank": [
    { "rank": 2946, "category": "Clothing, Shoes & Jewelry", "link": "https://www.amazon.com/gp/bestsellers/fashion" },
    { "rank": 6, "category": "Women's Pendant Necklaces", "link": "https://www.amazon.com/gp/bestsellers/fashion/7454934011" }
  ],
  "details": { "material": "Yellow Gold", "metal_type": "14k gold plated" }
}
```

All 23 endpoints are now live at `http://localhost:8000`.

## ✨ What Can I Get?

- 🛍️ **Full details on any product in 23 marketplaces** — price, seller, stock, delivery, specs, images, variants & AI review summary
- 🔍 **Search & browse every category** — sort by price, reviews or best sellers; filter by brand, Prime, rating & deals
- 🏆 **Top 100 Best Sellers in every category** — plus New Releases, Movers & Shakers, Most Wished For & Today's Deals
- 🏪 **Offers, sellers & influencers** — every seller's offer, seller ratings & feedback, influencer storefronts

## 🎥 Example: A Full Amazon Product

```json
{
  "asin": "B07QSFHT27",
  "title": "PAVOI 14K Gold Plated Crystal Solitaire 1.5 Carat (7.3mm) Cubic Zirconia Dainty Choker Necklace | Gold Necklaces for Women",
  "link": "https://www.amazon.com/dp/B07QSFHT27",
  "brand": { "name": "PAVOI", "store_link": "https://www.amazon.com/stores/PAVOIJewelry/page/6D60F9B2-5B35-4871-AEF7-73C2BF359213" },
  "price": { "amount": 13.45, "currency": "USD", "list_price": null },
  "availability": { "text": "In Stock", "is_in_stock": true },
  "buybox": {
    "seller": { "name": "PAVOI Jewelry", "id": "A1H1EU8178QTRH", "link": "https://www.amazon.com/sp?seller=A1H1EU8178QTRH" },
    "is_fulfilled_by_amazon": false
  },
  "rating": { "average": 4.4, "count": 18151, "histogram": { "5_star": 71, "4_star": 12, "3_star": 8, "2_star": 3, "1_star": 6 } },
  "bought_past_month": 3000,
  "best_sellers_rank": [
    { "rank": 6, "category": "Women's Pendant Necklaces", "link": "https://www.amazon.com/gp/bestsellers/fashion/7454934011" }
  ],
  "details": { "material": "Yellow Gold", "metal_type": "14k gold plated", "date_first_available": "April 18, 2019" },
  "images": [{ "link": "https://m.media-amazon.com/images/I/61n6j7tPrvL._AC_SL1500_.jpg", "variant": "MAIN" }],
  "variations": { "parent_asin": "B0F48ZYTDC", "count": 5 },
  "customers_say": {
    "summary": "Customers love this necklace for its high-shine CZ stone that maintains its sparkle over time, and appreciate its simple design.",
    "aspects": [{ "name": "quality", "sentiment": "positive", "mentions": 819, "mentions_percentage": 79 }]
  },
  "top_reviews": [
    { "id": "ROM1ZNS2SXNC3", "title": "Beautiful Quality Doesnt Tarnish", "rating": 5.0, "date": "2026-09-03", "is_verified_purchase": true }
  ]
}
```

*Trimmed for readability.*

## ⚡ Try It in 60s Without Installing

Want to check the data before setting anything up? The same API is hosted on Omkar Cloud.

1. [Open the playground](https://www.omkar.cloud/tools/amazon-scraper/playground?utm_source=github&utm_medium=readme&utm_campaign=amazon-scraper&utm_content=try-it) and click **Get Live Data**. No sign-up needed.
2. Change the parameters or pick another endpoint. All 23 have working example values.
3. Happy with the data? [Sign up free](https://www.omkar.cloud/auth/sign-up?redirect=/tools/amazon-scraper/playground&utm_source=github&utm_medium=readme&utm_campaign=amazon-scraper&utm_content=try-it-sign-up) for 1,000 calls every month, no credit card, and call it from your code, n8n, Make or Zapier.

Or run the open-source version above for **unlimited free** data on your own machine.

## 📚 Endpoints

23 endpoints cover everything you need.

| Endpoint | Path | Returns |
|---|---|---|
| Product Details | `/products/details` | Price, seller, stock, delivery, specs, images, variants & reviews in one call |
| Search Autocomplete | `/search/autocomplete` | Amazon's live search-box suggestions |
| Search Products | `/search` | Products with sort, price, brand, Prime, rating & deal filters, plus a summary of the page: top-10 buyers, revenue & a sell / maybe / skip verdict |
| Niche Check | `/niche` | One product idea checked in depth: the brands & sellers behind the top 10, buyer complaints, page two & a second search |
| Product Reviews | `/products/reviews` | Top reviews, star histogram & the AI "Customers say" summary |
| Product Offers | `/products/offers` | Every seller's offer with price, condition & delivery |
| Product Variations | `/products/variations` | Every size, color & style with its own ASIN |
| Bulk Products | `/products/bulk` | Price, stock & rating for up to 10 products at once |
| Product Lookup by Barcode | `/products/lookup` | Products matching a UPC, EAN, GTIN or ISBN |
| Search By Image | `/products/search-by-image` | Products that look like any picture, with prices, ratings & match scores |
| Best Sellers | `/best-sellers` | Top 100 Best Sellers, New Releases, Movers & Shakers & more |
| Best Seller Categories | `/best-sellers/categories` | The full best sellers category tree |
| Deals | `/deals` | Today's Deals with deal price, discount & end time |
| Categories / Category Tree | `/categories`, `/categories/tree` | Every department, and any category's parents & children |
| Category Products | `/categories/products` | Every product in a category, sortable and filterable |
| Seller Details / Feedback / Products | `/sellers/details`, `/sellers/feedback`, `/sellers/products` | Seller profile, ratings, customer feedback & full catalog |
| Influencer Details / Posts / List Products | `/influencers/details`, `/influencers/posts`, `/influencers/posts/products` | Influencer storefronts, idea lists & their products |
| Scrape Any Amazon URL | `/scrape` | Paste any Amazon link, get structured JSON back |

## 🔍 Exploring Parameters

The playground on Omkar Cloud is the easiest place to try parameters and see raw responses. Once a request looks right, run it locally for **unlimited free** data.

1. [Try the endpoints in the playground](https://www.omkar.cloud/tools/amazon-scraper/playground?utm_source=github&utm_medium=readme&utm_campaign=amazon-scraper&utm_content=exploring-parameters). Every parameter is pre-filled, so you see real data in one click.
2. Open the **Code** tab and copy the code.
3. Replace `https://amazon-scraper.omkar.cloud` with `http://localhost:8000` and drop the `API-Key` header. It now runs against your local API.

```python
import requests

# copied from the playground, host swapped for the local API
response = requests.get(
    "http://localhost:8000/products/details",
    params={"product": "B07QSFHT27"},
)
print(response.json())
```

## 💬 Have Questions? We Have Answers.

You're a developer — we know how hard completing a project can be. So we offer full support: just message us and we'll reply ✅ with a solution within 1 working day.

[![Message Us on WhatsApp about Amazon Scraper](https://raw.githubusercontent.com/omkarcloud/assets/master/images/whatsapp-us.png)](https://www.omkar.cloud/l/amazon-scraper-github-whatsapp)

[![Ask Us by Email about Amazon Scraper](https://raw.githubusercontent.com/omkarcloud/assets/master/images/ask-on-email.png)](mailto:happy.to.help@omkar.cloud?subject=Help%20with%20Amazon%20Scraper%20API&body=I%20need%20help%20using%20the%20Amazon%20Scraper%20API.)

## ⚡ Popular Scrapers by Omkar Cloud

- [**Google Maps Scraper (3,100+ GitHub Stars)**](https://github.com/omkarcloud/google-maps-scraper) — type "dentists in New York", get every business as a ready-to-call lead list: phones, emails, websites & reviews. Up to 100K free leads/month.
- [**G2 Scraper**](https://www.omkar.cloud/tools/g2-scraper) — G2 product details, ratings & AI-found contacts
- [**Website Email Contact Scraper**](https://www.omkar.cloud/tools/website-email-contact-scraper) — emails, phones & socials from any website
- [**AliExpress Scraper**](https://www.omkar.cloud/tools/aliexpress-scraper-api) — live product details, SKU variants, stock & shipping
- [**Booking Scraper**](https://www.omkar.cloud/tools/booking-scraper) — Booking.com hotels: prices, ratings, rooms & amenities
- [**Etsy Scraper**](https://www.omkar.cloud/tools/etsy-scraper) — Etsy products: prices, discounts, shops & variations

## ⭐ Love It? [Star It ⭐!](https://github.com/omkarcloud/amazon-scraper)

Star the repo ⭐ and become my star hero!

It's just 1 click, but it means the world to me.

[![Star us on GitHub](https://raw.githubusercontent.com/omkarcloud/google-maps-scraper/master/screenshots/star-us.png)](https://github.com/omkarcloud/amazon-scraper)
