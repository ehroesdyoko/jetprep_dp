# CSV Streaming

import csv
import json
import os
from collections import defaultdict

base_path = '/Users/erlanggaroesdyoko/Documents/JET Prep/'
customer_path = os.path.join(base_path, 'clean_customer_info.csv')
order_path = os.path.join(base_path, 'order_history.csv')

# ==========================================
# PHASE 1: LOAD THE REFERENCE MAP ONLY
# ==========================================
def load_customer_map(csv_path):
    """Loads ONLY the small dimension table into memory for O(1) lookups."""
    profile_map = {}
    try:
        with open(csv_path, 'r', encoding='utf-8-sig') as file:
            reader = csv.DictReader(file)
            for row in reader:
                cust_id = str(row.get('customer_id', '')).strip()
                if cust_id:
                    profile_map[cust_id] = row
        print(f"Loaded {len(profile_map)} customer profiles into reference map.")
    except FileNotFoundError:
        print("CRITICAL: Customer map file missing.")
    return profile_map

# ==========================================
# PHASE 2 & 3: STREAM, CLEAN, AND AGGREGATE
# ==========================================
def stream_clean_and_aggregate(order_csv_path, profile_map):
    """Streams the massive fact table row-by-row. Never loads the file into RAM."""
    clean_merged_data = [] # We still save the clean rows to write to CSV later
    dlq_merge = []
    
    # Set up our Gold Tier aggregator
    stats = defaultdict(lambda: {
        'total_sales': 0.0, 
        'num_of_orders': 0,
        'total_items': 0,
        'total_kpt': 0.0,
        'total_wait': 0.0,
        'customer_set': set()
    })

    with open(order_csv_path, 'r', encoding='utf-8-sig') as file:
        reader = csv.DictReader(file)
        
        # THE CONVEYOR BELT: One row at a time
        for row in reader:
            try:
                cust_id = str(row.get('Customer ID', '')).strip()

                if not cust_id or cust_id == 'None':
                    raise ValueError('Customer ID missing.')
                if cust_id not in profile_map:
                    raise ValueError(f'Customer ID {cust_id} not in Database.')

                merged_data = row.copy()

                # Trust Boundary
                merged_data['Total'] = float(merged_data.get('Total', 0.0))
                merged_data['KPT duration (minutes)'] = float(merged_data.get('KPT duration (minutes)', 0.0))
                merged_data['Rider wait time (minutes)'] = float(merged_data.get('Rider wait time (minutes)', 0.0))

                # PII Removal using our Reference Map
                customer_data = profile_map[cust_id].copy()
                customer_data.pop('phone_number', None)
                customer_data.pop('email', None)
                
                merged_data.update(customer_data)
                merged_data['merge_status'] = 'SUCCESS'
                
                # Append to our Silver Tier output list
                clean_merged_data.append(merged_data)

                # --- INSTANT AGGREGATION ---
                # We calculate the math right now while the row is in memory!
                res_name = merged_data.get('Restaurant name', 'Unknown')
                res = stats[res_name]

                res['num_of_orders'] += 1
                res['total_sales'] += merged_data['Total']
                res['customer_set'].add(cust_id)
                res['total_kpt'] += merged_data['KPT duration (minutes)']
                res['total_wait'] += merged_data['Rider wait time (minutes)']

                raw_items = merged_data.get('Items in order', '')
                if raw_items:
                    for item_entry in raw_items.split(','):
                        try: 
                            res['total_items'] += int(item_entry.strip().split(' x ')[0])
                        except (ValueError, TypeError, IndexError):
                            res['total_items'] += 1

            except Exception as e:
                dlq_merge.append({
                    'error_log': str(e),
                    'original_record': row
                })
                
    print(f'Stream complete. SUCCESS: {len(clean_merged_data)} | DLQ: {len(dlq_merge)}')
    
    # Finalize Gold Math
    final_table = []
    for name, data in stats.items():
        count = data['num_of_orders']
        final_table.append({
            'restaurant_name': name,
            'total_sales': round(data['total_sales'], 2),
            'num_of_orders': count,
            'total_items_sold': data['total_items'],
            'avg_basket_size': round(data['total_items']/count, 2) if count > 0 else 0,
            'avg_kpt': round(data['total_kpt']/count, 2) if count > 0 else 0,
            'avg_time': round(data['total_wait']/count, 2) if count > 0 else 0,
            'unique_customers': len(data['customer_set'])
        })
        
    return clean_merged_data, dlq_merge, sorted(final_table, key=lambda x: x['total_sales'], reverse=True)

# ==========================================
# EXECUTION WORKFLOW
# ==========================================

# 1. Load the small reference map
my_profile_map = load_customer_map(customer_path)

# 2. Stream the massive file against the map and get all our final data
clean_data, bad_data, gold_metrics = stream_clean_and_aggregate(order_path, my_profile_map)

# 3. Save the results (assuming your save_to_csv and save_to_json functions are defined)
# save_to_csv(clean_data, 'silver_clean_orders.csv')
# save_to_json(bad_data, 'dlq_failed_orders.json') 
# save_to_csv(gold_metrics, 'gold_restaurant_metrics.csv')