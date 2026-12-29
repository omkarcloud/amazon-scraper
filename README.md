# 🛒 Amazon Scraper

- 🏆 Ask Claude what to sell on Amazon.
- 📉 Let Claude check your Amazon prices every morning.
- 🆓 Plus a free, open-source Amazon scraper that gets you unlimited product details, prices, stock, reviews, sellers & more.
- 📦 Want your whole category researched for you? [Get hundreds of product ideas, done for you](#-get-hundreds-of-winning-product-ideas-for-your-category).

## 🏆 Find Winning Products to Sell on Amazon with Claude

[![Amazon Product Research with Claude AI (video)](https://raw.githubusercontent.com/omkarcloud/amazon-scraper/master/amazon-product-research-claude-video.jpg)](https://www.youtube.com/watch?v=W41Kq4PsA1c)

Ask Claude:

```
Find me a product to sell on Amazon in kitchen.
```

About two minutes later, you get 10 ideas scored from Amazon's real sales. From the video (5 of the 10):

| Idea | Verdict | Buyers a month | Revenue a month | Typical price | New sellers winning |
|---|---|---|---|---|---|
| Rolling knife sharpener | 🟢 Worth testing | 52,900+ | $3,712,000+ | $42.49 | 8 |
| Acacia wood utensil set | 🟢 Worth testing | 76,800+ | $3,425,000+ | $52.49 | 10 |
| Titanium cutting board | 🟢 Worth testing | 57,300+ | $2,789,000+ | $54.98 | 12 |
| Sourdough starter kit | 🟡 Maybe | 53,100+ | $2,408,000+ | $39.98 | 4 |
| Kitchen sink organizer rack | 🟡 Maybe | 27,300+ | $427,000+ | $17.98 | 4 |

### 📦 Get Hundreds of Winning Product Ideas for Your Category

Claude gives you 10 ideas a run. Want the whole category? We research it for you.

You tell us your category. We go through all of it on Amazon and send you:

- ✅ **Hundreds of product ideas, not 10.** Each one is marked 🟢 Worth testing, 🟡 Maybe or 🔴 Skip.
- ✅ **The complete analysis of every idea.** Buyers a month, revenue a month, typical price and new sellers winning, as in the table above.
- ✅ **Real sales numbers.** Everything comes from Amazon's own "bought in past month" numbers.
- ✅ **Done for you.** No tools to learn and no weeks of research.

**From $800, with a 30-day refund guarantee.** Not happy with the research? Ask within 30 days and you get your money back.

One wrong product costs you more than that in unsold stock.

Message us your category, and we'll reply within 1 working day:

[![Message Us on WhatsApp about Amazon Category Research](https://raw.githubusercontent.com/omkarcloud/assets/master/images/whatsapp-us.png)](https://www.omkar.cloud/l/whatsapp-chat?text=Hi%2C%20I%20want%20Amazon%20category%20research%20for%20product%20ideas.%20My%20category%20is%3A%20)

## 📉 Track Amazon Prices Every Morning with Claude

[![Claude Checks My Amazon Prices Every Morning (video)](https://raw.githubusercontent.com/omkarcloud/amazon-scraper/master/amazon-price-tracker-video.jpg)](https://www.youtube.com/watch?v=QFvV2sbtgIw)

Ask Claude:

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

## ⚡ Install Both Skills (Free, 1 Minute)

Both skills come in one plugin. Install it on the Claude website or in Claude Code. You get 1,000 free calls a month, no credit card needed.

### Option 1: Claude website

1. Go to **Plugins → Add → Add marketplace**.
2. Type `omkarcloud/amazon-scraper`, select it, and click **Sync**.
3. Open the **Amazon Price Tracker by Omkar Cloud** plugin, add it, and click **Connect**.
4. You will be taken to the Omkar Cloud sign-up page. Sign up with Google and click **Allow**.

### Option 2: Claude Code

1. Run these commands in your terminal:

   ```bash
   claude plugin marketplace add omkarcloud/amazon-scraper
   claude plugin install amazon-scraper@omkarcloud
   claude mcp login plugin:amazon-scraper:omkar-cloud
   ```

2. The last command opens your browser. Sign up with Google and click **Allow**.

### Try it

Open a new chat and ask Claude for product research or price tracking:

```
Find me a product to sell on Amazon in kitchen.
```

```
Find the 10 best-selling robot vacuums on Amazon and track their prices.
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
