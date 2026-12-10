---
title: "Enriching Elasticsearch Data Without the Pain: Fix N+1 Queries with Batching and Caching"
date: 2026-12-10
tags: ["python", "elasticsearch", "redis", "caching", "performance", "database", "n-plus-one", "backend-development"]
summary: "Elasticsearch returns ids. Your API needs names, sellers and ratings. Here is how to fill them in with one batched query per type and a cache."
canonicalURL: "https://dev.to/bagher/enriching-elasticsearch-data-without-the-pain-470g"
cover:
  image: "cover.jpeg"
  alt: "Diagram comparing 40+ database lookups from N+1 queries with 2 batched and cached queries for search results"
  caption: "N+1 lookups vs. batching and caching"
  relative: true
ShowToc: true
TocOpen: false
---

Elasticsearch returns ids. Your API needs names, sellers and ratings. Here is how to fill them in with one batched query per type and a cache.

A typical product search in Elasticsearch returns documents like `{"id": 17, "title": "...", "category_id": 4, "seller_id": 9}`. Your API response, though, needs the category name, the seller's name and rating, and maybe more. Keeping that data out of the index is often the right call: renaming a category should not mean reindexing a million documents. So you complete the results after the search.

That step is where search endpoints quietly get slow. This post shows how [fast-resource](https://github.com/bagher/fast-resource), a small Python data resolution engine, handles it with batching and caching.

## The problem: N+1 queries on every search request

The first version looks harmless:

```python
hits = [h["_source"] for h in response["hits"]["hits"]]
for hit in hits:
    hit["category"] = get_category(hit["category_id"])
    hit["seller"] = get_seller(hit["seller_id"])
```

With 20 results per page, that is 40 extra lookups on every search request, and they usually run one after another. The page also contains maybe 5 distinct categories, so you load the same category several times per request. Across requests it is worse: the same popular categories and sellers are fetched again on every search. Then you add a cache by hand, and now you own keys, TTLs and invalidation too.

## Fix N+1 queries with batching: one query per entity type

With fast-resource you declare what a finished result looks like and the engine decides how to load it. First, a loader whose `load_many()` fetches many ids in one query:

```python
class CategoryLoader:
    def __init__(self, db):
        self.db = db

    async def load_many(self, context, identities):
        rows = await self.db.fetch(
            "SELECT id, title FROM categories WHERE id = ANY($1)",
            list(identities),
        )
        return {row["id"]: dict(row) for row in rows}
```

`SellerLoader` looks the same. Then describe the result:

```python
from fast_resource import Field, Resource


class CategoryResource(Resource):
    id = Field()
    title = Field()

    class Meta:
        identity = "id"


class SellerResource(Resource):
    id = Field()
    name = Field()
    rating = Field()

    class Meta:
        identity = "id"


class ProductResult(Resource):
    id = Field()
    title = Field()
    price = Field()
    category = Field(
        resource=CategoryResource, source="category_id", loader=category_loader
    )
    seller = Field(
        resource=SellerResource, source="seller_id", loader=seller_loader
    )

    class Meta:
        identity = "id"
```

Now the search endpoint is short:

```python
async def search(q: str):
    response = await es.search(index="products", query={"match": {"title": q}}, size=20)
    hits = [h["_source"] for h in response["hits"]["hits"]]

    return await ProductResult.collection(hits).aresolve(
        fields=["id", "title", "price", "category.title", "seller.name", "seller.rating"]
    )
```

For a collection, the engine gathers every `category_id` and `seller_id` across all 20 hits, groups them by loader, and calls `load_many()` once per group. Repeated entities are resolved once, because the collection shares a single identity map. Your 40 lookups become 2 queries, no matter how many results are on the page.

The `fields=[...]` list is a bonus: nested selection such as `category.title` returns only what the response needs, so one definition can serve both a compact list view and a detailed view.

## Caching: wrap the loader, not every call site

Batching fixes one request. A cache fixes the repetition between requests: the same popular categories and sellers show up in search after search.

The `category_loader` and `seller_loader` in the code above were placeholders. This is how you actually create them. Wrap each plain loader in `CachedLoader`, once, at import time, and pass that same object to the fields:

```python
from fast_resource import Cache, CachedLoader, Field, Resource

# 1. Resources first (the cached loaders need to know what they load)
class CategoryResource(Resource):
    id = Field()
    title = Field()

    class Meta:
        identity = "id"


class SellerResource(Resource):
    id = Field()
    name = Field()
    rating = Field()

    class Meta:
        identity = "id"


# 2. Cached loaders: created once and shared by every request
category_loader = CachedLoader(
    CategoryLoader(db),
    Cache(ttl=300),  # categories rarely change: 5 minutes
    resource=CategoryResource,
    name="category",
)
seller_loader = CachedLoader(
    SellerLoader(db),
    Cache(ttl=60),  # ratings change more often: 1 minute
    resource=SellerResource,
    name="seller",
)


# 3. The result resource uses them exactly as before
class ProductResult(Resource):
    id = Field()
    title = Field()
    price = Field()
    category = Field(
        resource=CategoryResource, source="category_id", loader=category_loader
    )
    seller = Field(
        resource=SellerResource, source="seller_id", loader=seller_loader
    )

    class Meta:
        identity = "id"
```

The cache lives inside the loader object, so create it once per process and never inside the request handler. Each loader also gets its own TTL, which is handy when some data changes faster than the rest.

The `search()` function does not change at all. To see the cache working, add a log line to `load_many()`:

```python
async def load_many(self, context, identities):
    print("categories query:", list(identities))  # runs only on cache misses
    ...
```

Then call the endpoint a few times:

```python
await search("python book")  # prints: categories query: [4, 7, 12]
await search("python book")  # prints nothing: everything came from the cache
await search("django book")  # prints only categories not seen yet, e.g. [15]
```

The cache and batching work together. `load_many()` reads the cache with one batch call, and only the ids that are missing go to your database, again in a single query. The third call shows why this matters: a different search, but mostly the same categories, so the database sees only the new ones.

## Sharing the cache between workers

The default backend is in-memory, so every API worker has its own cache. If you run several workers, point the loaders at Redis so they share one:

```python
import redis.asyncio as aioredis
from fast_resource import AsyncRedisBackend, Cache, CachedLoader

client = aioredis.Redis.from_url("redis://localhost:6379/0")
backend = AsyncRedisBackend(client, prefix="enrich:")

category_loader = CachedLoader(
    CategoryLoader(db),
    Cache(ttl=300, backend=backend),
    resource=CategoryResource,
    name="category",
)
```

Nothing else in your code changes.

## Keeping it fresh

- When a category or seller is edited, reload that one entity right away: `await category_loader.refresh(context, 4)`.
- To drop everything a loader cached (for example after a data migration), bump the version: `Cache(ttl=300, version=2)`.
- Cache keys include the tenant from your request context by default, so one tenant never sees another's cached data.

## Caveats

- It is alpha software (2.0.0a2), so install with `pip install --pre fast-resource` and pin the version.
- It is not an Elasticsearch client. It shapes and loads data; you still run the search with the official client.
- A cache means data can be stale for up to the TTL. Pick a TTL your product can live with, and refresh entities on update when it cannot.

## Wrapping up

Search-time enrichment is hard because the logic is trivial and the performance details are not. Declaring the result shape and letting an engine batch the loads and cache the entities keeps the endpoint short and the database calm. The code is at [github.com/bagher/fast-resource](https://github.com/bagher/fast-resource) (Apache-2.0), and feedback from real search workloads is very welcome.
