# Star Schema Naming and Review

## Reference diagram

[Open the original Star Schema image](../../docs%20/architecture/Star%20Schema.png)

![Retail Star Schema](../../docs%20/architecture/Star%20Schema.png)

## Naming convention applied

- Keep the existing physical table prefixes and names: `Dim*` for dimensions and `Fact*` for facts. This preserves the approved visual model and avoids unnecessary table renames.
- Use `snake_case` for column identifiers, consistent with the source-contract identifiers already used by this project (for example, `customer_id`, `store_id`, and `product_id`).
- Use `*_key` for warehouse surrogate keys and foreign keys.
- Use `*_id` for source/business identifiers.
- Use role-specific date foreign keys when a fact references the date dimension for different business events.

## Column-name mapping used in the diagram

| Existing label | Applied identifier |
|---|---|
| CurrencyKey | `currency_key` |
| CurrencyCode | `currency_code` |
| CurrencyName | `currency_name` |
| DateKey | `date_key` (role-specific in facts) |
| FullDate | `full_date` |
| Day | `day_of_month` |
| Month | `month_number` |
| MonthName | `month_name` |
| Quarter | `calendar_quarter` |
| Year | `calendar_year` |
| StoreKey / StoreID / StoreName | `store_key` / `store_id` / `store_name` |
| ProductKey / ProductID / ProductName | `product_key` / `product_id` / `product_name` |
| CustomerKey / CustomerID / CustomerName | `customer_key` / `customer_id` / `customer_name` |
| ChannelKey / ChannelName / ChannelType | `sales_channel_key` / `sales_channel_name` / `sales_channel_type` |
| OrderLineKey / OrderID | `order_line_key` / `order_id` |
| OrderDateKey | `order_date_key` |
| OrderStatus | `order_status` |
| UnitPrice | `unit_price` |
| OrderLineAmount | `order_line_amount` |
| TotalAmount / TotalCost | `total_amount` / `total_cost` |

The fact-specific date keys in the editable diagram are named `rate_date_key`, `weather_date_key`, `snapshot_date_key`, `order_date_key`, and `sales_date_key` to make each date role explicit.

## Design review notes — decisions still required

1. **FactSales vs FactOrderLines grain:** document exactly what one row represents in each table. Their measures overlap, but that alone does not prove the tables are duplicates.
2. **Discount semantics:** confirm whether `discount` is an amount, a percentage, or a source value whose unit varies. Do not rename it to `discount_amount` or `discount_percentage` until confirmed.
3. **Sales currency:** confirm whether sales can be recorded in more than one currency. `DimCurrency` currently serves the exchange-rate fact; the sales facts do not currently show a currency foreign key.
4. **Fact grains:** document the intended grain for each fact:
   - `FactExchangeRates`: one rate per date and base/target currency pair.
   - `FactWeather`: one weather observation per date and store (confirm observation frequency).
   - `FactInventory`: one inventory snapshot per date, store, and product.
   - `FactOrderLines`: one row per order line.
   - `FactSales`: still needs an explicit business grain.
5. **Measures:** define the business formulas and inclusions for `order_line_amount`, `total_amount`, `total_cost`, and `profit` before implementing KPIs.

These notes do not change the business design. They identify the points that need confirmation before the schema is treated as final.
