import os
import json
import random
import time

current_dir = os.path.dirname(os.path.abspath(__file__))
output_dir = os.path.join(current_dir, "input_stream")
os.makedirs(output_dir, exist_ok=True)

print("\n Smartwatch simulation is active.\n")

counter = 1
try:
    while True:
        if random.choice(["normal", "kritis"]) == "normal":
            data = {
                "heart_rate_bpm": round(random.uniform(60.0, 95.0), 2),
                "saturasi_oksigen": round(random.uniform(96.0, 100.0), 2),
                "gejala_pusing": float(random.choice([0.0, 0.0, 0.0, 1.0]))
            }
        else:
            data = {
                "heart_rate_bpm": round(random.choice([random.uniform(35.0, 48.0), random.uniform(135.0, 170.0)]), 2),
                "saturasi_oksigen": round(random.uniform(85.0, 93.0), 2),
                "gejala_pusing": float(random.choice([0.0, 1.0]))
            }

        # Use a timestamp to ensure unique filenames on every run
        timestamp = int(time.time() * 1000)
        file_path = os.path.join(output_dir, f"vitals_{timestamp}.json")
        with open(file_path, 'w') as f:
            json.dump(data, f)
            
        print(f" [Smartwatch Kirim Data #{counter}]: {data}")
        counter += 1
        time.sleep(2)
        
except KeyboardInterrupt:
    print("\nSmartwatch simulator turned off.")