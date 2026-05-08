# Magic Car Data Pipeline Documentation

This project orchestrates a three-stage data lifecycle: 
1. **eBay Data Ingestion**: Collecting raw data from eBay.
2. **Data Transformation & GenAI**: Processing raw data, generating optimized content, and formatting for Shopify.
3. **Shopify Synchronization**: Importing prepared data into the Shopify store.

---

## 1. eBay Data Ingestion (`azfunction-fetchebay`)

This function handles the discovery and detailed retrieval of item data from the eBay Browse API.

| Stage | Process | Source (Input) | Target (Output) | Format |
| :--- | :--- | :--- | :--- | :--- |
| **Search** | `initialsummary` / `dailydata` | eBay Browse API (Search) | `Files/Raw Detail/Search Summary` | Delta Table |
| **Detail Fetch** | `detaildata` | `Files/Raw Detail/Search Summary` | `Files/Raw Detail/Item Detail` | Delta Table |
| **Error Log** | 404/Not Found items | eBay Browse API (Details) | `Files/Raw Detail/Not Found` | Delta Table |

---

## 2. Data Transformation & GenAI (`azfunction_transformebay`)

This function bridges the gap between raw eBay data and Shopify-ready formats. **This process is entirely incremental.**

| Stage | Process | Source (Input) | Target (Output) | Format |
| :--- | :--- | :--- | :--- | :--- |
| **Raw Transform** | `transform_raw` | `Files/Raw Detail/Item Detail` | `Files/Detail Format Shopify/Raw Detail Format Shopify` | Delta Table |
| **GenAI Opt** | `generate_genai` | `Files/Detail Format Shopify/Raw Detail Format Shopify` | `Files/Detail Format Shopify/GenAI` | Delta Table |
| **Format Clean** | `transform_clean` | `Files/Detail Format Shopify/GenAI` | `Files/Detail Format Shopify/Detail Format Shopify` | Delta Table |

### Key Features
- **Incremental Deduplication**: Each transformation step checks existing tables and processes only new `itemId`s or handles.
- **GenAI Integration**: Automatically generates optimized titles and descriptions using OpenAI.
- **SKU & Barcode Management**: Incremental SKU generation and unique barcode assignment.
- **Pricing Logic**: Dynamic pricing based on product categories (Units vs. Spare parts).

---

## 3. Shopify Data Sync (`function-magiccars-dailyimportshopify`)

This function manages the import and update of products on the Shopify platform.

| Process | Source (Input Path) | Target (Platform/Path) | Success Tracker Path |
| :--- | :--- | :--- | :--- |
| **Bulk Import** | `Files/Final Import Shopify/*.csv` | Shopify Store (GraphQL) | `Files/Status Import Shopify` |
| **File Update** | `Files/Final Import Shopify/*.csv` | Shopify Store (Files API) | `Files/Status Update Files Shopify` |
| **Product Delete** | `Files/Suspect Deleted/` | Shopify Store (Delete API) | N/A |

### Logic Workflow
1. **Deduplication**: Files in `Files/Final Import Shopify/` are processed against the `Files/Status Import Shopify` tracker.
2. **Batch Processing**: Processes "chunks" of data to manage memory/API constraints.

---

## 4. Automation & Orchestration (Azure Logic Apps)

The pipeline is fully automated via the `unified_ebay_to_shopify` Logic App definition.

| Trigger | Schedule | Sequence |
| :--- | :--- | :--- |
| Daily | 00:00 PST | Ingestion → Normalize → AI Generate → Clean/Price → Shopify Import |

---

## 5. Storage Utilities

All storage operations are handled via the `azure_storage_utility` in `utils.py`, leveraging **Delta Lake** for ACID transactions and memory-efficient column projection.
