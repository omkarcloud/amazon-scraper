"""Cache TTL per /amazon/* endpoint (cache.py, keyed on the validated
params — marshmallow fills the defaults, so `?page=1` and no `page` share a
row, and the id-form / link-form of a RefField share a row too).

A route that shows a price is never cached: search, category products,
lookup, search by image, product details, offers, bulk, scrape, best
sellers, deals, seller products and influencer post products read Amazon
on every call (no `cache=` on their routes in routes.py, no TTL here).
People run price monitors on them, and a monitor that is handed a stored
answer reports a price Amazon no longer shows; a bulk answer stored with
failed rows also handed the same failures back for its hour (2026-12-10).
The cache gave little for it: over 14 days it answered 2% of the
product-details calls and 9% of the searches.

What stays cached carries no price and moves slowly: suggestions, the
category lists, a product's variation matrix and top reviews, seller and
influencer profiles."""
from datetime import timedelta

# --- search / discovery ------------------------------------------------------
AUTOCOMPLETE_CACHE = timedelta(days=1)
CATEGORIES_CACHE = timedelta(days=7)
CATEGORY_TREE_CACHE = timedelta(days=3)

# --- products ----------------------------------------------------------------
VARIATIONS_CACHE = timedelta(hours=6)
REVIEWS_CACHE = timedelta(hours=3)

# --- rankings ----------------------------------------------------------------
BESTSELLER_CATEGORIES_CACHE = timedelta(days=7)

# --- sellers / influencers ------------------------------------------------------
SELLER_CACHE = timedelta(hours=12)
SELLER_FEEDBACK_CACHE = timedelta(hours=6)
INFLUENCER_CACHE = timedelta(hours=12)
INFLUENCER_POSTS_CACHE = timedelta(hours=6)
