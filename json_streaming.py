import json
import csv
import os
from collections import defaultdict

# ==========================================
# SETUP & FILE PATHS
# ==========================================
base_path = '/Users/erlanggaroesdyoko/Documents/JET Prep/'
customer_path = os.path.join(base_path, 'clean_customer_info.json')  
order_stream_path = os.path.join(base_path, 'order_history.jsonl')    
silver_output_path = os.path.join(base_path, 'silver_clean_orders.csv')
dlq_output_path = os.path.join(base_path, 'dlq_failed_orders.json')

# ==========================================
# PHASE 1: LOAD THE REFERENCE MAP
# ==========================================
def load_customer_map_json(filepath):
    """Loads the small dimension table into RAM for O(1) lookups."""
    profile_map = {}
    try:
        with open(filepath, 'r', encoding='utf-8') as file:
            customers = json.load(file) 
            profile_map = {str(p.get('customer_id')): p for p in customers if 'customer_id' in p}
        print(f"Loaded {len(profile_map)} customer profiles.")
    except Exception as e:
        print(f"CRITICAL: Failed to load customer map: {e}")
    return profile_map

# ==========================================
# PHASE 2: HELPER FUNCTIONS (Testable & Modular)
# ==========================================
def clean_and_mask_row(row, profile_map):
    """Processes exactly ONE row. Handles the Trust Boundary and PII."""
    cust_id = str(row.get('Customer ID', '')).strip()
    
    # 1. Audit
    if not cust_id or cust_id == 'None':
        raise ValueError('Customer ID missing.')
    if cust_id not in profile_map:
        raise ValueError(f'Customer ID {cust_id} not in Database.')

    clean_row = row.copy()
    
    # 2. Trust Boundary
    clean_row['Total'] = float(clean_row.get('Total', 0.0))
    clean_row['KPT duration (minutes)'] = float(clean_row.get('KPT duration (minutes)', 0.0))
    clean_row['Rider wait time (minutes)'] = float(clean_row.get('Rider wait time (minutes)', 0.0))

    # 3. PII Masking
    customer_data = profile_map[cust_id].copy()
    customer_data.pop('phone_number', None)
    customer_data.pop('email', None)
    
    clean_row.update(customer_data)
    clean_row['merge_status'] = 'SUCCESS'
    
    return clean_row, cust_id

def update_gold_metrics(clean_row, cust_id, stats):
    """Updates the math for ONE row."""
    res_name = clean_row.get('Restaurant name', 'Unknown')
    res = stats[res_name]

    res['num_of_orders'] += 1
    res['total_sales'] += clean_row['Total']
    res['customer_set'].add(cust_id)
    res['total_kpt'] += clean_row['KPT duration (minutes)']
    res['total_wait'] += clean_row['Rider wait time (minutes)']

    raw_items = clean_row.get('Items in order', '')
    if raw_items:
        for item_entry in raw_items.split(','):
            try: 
                res['total_items'] += int(item_entry.strip().split(' x ')[0])
            except (ValueError, TypeError, IndexError):
                res['total_items'] += 1

# ==========================================
# PHASE 3: THE MAIN STREAMING LOOP
# ==========================================
def run_streaming_pipeline(stream_input_path, profile_map, silver_csv_path, dlq_json_path):
    """The Conveyor Belt: Passes data to helpers and writes to disk immediately."""
    dlq_merge = []
    success_count = 0
    
    stats = defaultdict(lambda: {
        'total_sales': 0.0, 'num_of_orders': 0, 'total_items': 0,
        'total_kpt': 0.0, 'total_wait': 0.0, 'customer_set': set()
    })

    with open(stream_input_path, 'r', encoding='utf-8') as infile, \
         open(silver_csv_path, 'w', newline='', encoding='utf-8-sig') as outfile:
        
        csv_writer = None 
        
        for line in infile:
            line = line.strip()
            if not line:
                continue
                
            try:
                # 1. Grab the box
                raw_row = json.loads(line)
                
                # 2. Send box to the cleaning station (Helper 1)
                clean_row, cust_id = clean_and_mask_row(raw_row, profile_map)
                
                # 3. Write it immediately (Zero Memory Buildup)
                if csv_writer is None:
                    csv_writer = csv.DictWriter(outfile, fieldnames=clean_row.keys())
                    csv_writer.writeheader()
                    
                csv_writer.writerow(clean_row) 
                success_count += 1

                # 4. Update the math (Helper 2)
                update_gold_metrics(clean_row, cust_id, stats)

            except Exception as e:
                # Route to DLQ if ANYTHING in the helper functions failed
                dlq_merge.append({
                    'error_log': str(e),
                    'original_record': line
                })
                
    # Loop is finished. Save DLQ to JSON.
    with open(dlq_json_path, 'w', encoding='utf-8') as dlq_file:
        json.dump(dlq_merge, dlq_file, indent=4)
        
    print(f'Stream complete. SUCCESS: {success_count} | DLQ: {len(dlq_merge)}')
    
    # Finalize Gold Math Averages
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
# PHASE 4: SAVE GOLD METRICS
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
print("--- Starting Modular Streaming Pipeline ---")

my_profile_map = load_customer_map_json(customer_path)

gold_metrics = run_streaming_pipeline(
    stream_input_path=order_stream_path, 
    profile_map=my_profile_map, 
    silver_csv_path=silver_output_path, 
    dlq_json_path=dlq_output_path
)

save_gold_csv(gold_metrics, 'gold_restaurant_metrics.csv')

print("--- Pipeline Complete ---")
