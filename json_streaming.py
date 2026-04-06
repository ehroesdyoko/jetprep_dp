# JSON Streaming

import json
import csv
import os
from collections import defaultdict

# ==========================================
# SETUP & FILE PATHS
# ==========================================
base_path = '/Users/erlanggaroesdyoko/Documents/JET Prep/'
customer_path = os.path.join(base_path, 'clean_customer_info.json')  # Standard JSON
order_stream_path = os.path.join(base_path, 'order_history.jsonl')    # Streaming JSONL
silver_output_path = os.path.join(base_path, 'silver_clean_orders.csv')
dlq_output_path = os.path.join(base_path, 'dlq_failed_orders.json')

# ==========================================
# PHASE 1: LOAD THE REFERENCE MAP (Standard JSON)
# ==========================================
def load_customer_map_json(filepath):
    """Loads the small dimension table into RAM for O(1) lookups."""
    profile_map = {}
    try:
        with open(filepath, 'r', encoding='utf-8') as file:
            customers = json.load(file) # Standard load for small file
            profile_map = {str(p.get('customer_id')): p for p in customers if 'customer_id' in p}
        print(f"Loaded {len(profile_map)} customer profiles.")
    except Exception as e:
        print(f"CRITICAL: Failed to load customer map: {e}")
    return profile_map

# ==========================================
# PHASE 2: STREAM, AUDIT, WRITE & AGGREGATE 
# ==========================================
def process_streaming_pipeline(stream_input_path, profile_map, silver_csv_path, dlq_json_path):
    """The Holy Grail: Reads JSONL line-by-line and writes to CSV simultaneously."""
    dlq_merge = []
    success_count = 0
    
    # 1. Setup Gold Tier Aggregator
    stats = defaultdict(lambda: {
        'total_sales': 0.0, 
        'num_of_orders': 0,
        'total_items': 0,
        'total_kpt': 0.0,
        'total_wait': 0.0,
        'customer_set': set()
    })

    # 2. Open BOTH the input stream and the output CSV simultaneously
    with open(stream_input_path, 'r', encoding='utf-8') as infile, \
         open(silver_csv_path, 'w', newline='', encoding='utf-8-sig') as outfile:
        
        csv_writer = None # We will initialize this when we get our first clean row
        
        # 3. THE CONVEYOR BELT: Process one line at a time
        for line in infile:
            line = line.strip()
            if not line:
                continue
                
            try:
                # Load String: Convert the text line into a Python Dictionary
                row = json.loads(line)
                
                # --- THE AUDIT ---
                cust_id = str(row.get('Customer ID', '')).strip()
                if not cust_id or cust_id == 'None':
                    raise ValueError('Customer ID missing.')
                if cust_id not in profile_map:
                    raise ValueError(f'Customer ID {cust_id} not in Database.')

                merged_data = row.copy()

                # --- TRUST BOUNDARY ---
                merged_data['Total'] = float(merged_data.get('Total', 0.0))
                merged_data['KPT duration (minutes)'] = float(merged_data.get('KPT duration (minutes)', 0.0))
                merged_data['Rider wait time (minutes)'] = float(merged_data.get('Rider wait time (minutes)', 0.0))

                # --- PII REMOVAL ---
                customer_data = profile_map[cust_id].copy()
                customer_data.pop('phone_number', None)
                customer_data.pop('email', None)
                
                merged_data.update(customer_data)
                merged_data['merge_status'] = 'SUCCESS'
                
                # --- INSTANT SILVER WRITE (Zero Memory Buildup) ---
                if csv_writer is None:
                    # Dynamically grab the headers from the first successful row
                    csv_writer = csv.DictWriter(outfile, fieldnames=merged_data.keys())
                    csv_writer.writeheader()
                    
                # Save to hard drive and forget it!
                csv_writer.writerow(merged_data) 
                success_count += 1

                # --- INSTANT GOLD AGGREGATION ---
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
                # --- DLQ ROUTING ---
                dlq_merge.append({
                    'error_log': str(e),
                    'original_record': line # We save the raw, broken JSON string
                })
                
    # 4. Loop is finished. Save DLQ to JSON.
    with open(dlq_json_path, 'w', encoding='utf-8') as dlq_file:
        json.dump(dlq_merge, dlq_file, indent=4)
        
    print(f'Stream complete. SUCCESS: {success_count} | DLQ: {len(dlq_merge)}')
    
    # 5. Finalize Gold Math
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
        
    return sorted(final_table, key=lambda x: x['total_sales'], reverse=True)

# ==========================================
# PHASE 3: SAVE GOLD METRICS
# ==========================================
def save_gold_csv(data, filename):
    if not data:
        return
    full_path = os.path.join(base_path, filename)
    with open(full_path, 'w', newline='', encoding='utf-8-sig') as file:
        writer = csv.DictWriter(file, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)
    print(f'Gold metrics saved to {filename}.')

# ==========================================
# EXECUTION WORKFLOW
# ==========================================
print("--- Starting True Streaming Pipeline ---")

# 1. Load Dimension Table (Standard JSON)
my_profile_map = load_customer_map_json(customer_path)

# 2. Stream JSONL Fact Table, Write Silver CSV, generate Gold math
gold_metrics = process_streaming_pipeline(
    stream_input_path=order_stream_path, 
    profile_map=my_profile_map, 
    silver_csv_path=silver_output_path, 
    dlq_json_path=dlq_output_path
)

# 3. Save Gold aggregations
save_gold_csv(gold_metrics, 'gold_restaurant_metrics.csv')

print("--- Pipeline Complete ---")