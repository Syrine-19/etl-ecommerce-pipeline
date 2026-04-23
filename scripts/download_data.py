import kagglehub
import os
import shutil

print("📥 Downloading dataset...")

path = kagglehub.dataset_download("carrie1/ecommerce-data")

print("Downloaded to:", path)

files = os.listdir(path)
print("Files found:", files)

csv_file = [f for f in files if f.endswith(".csv")][0]

src = os.path.join(path, csv_file)
dst = "data/ecommerce.csv"

shutil.copy(src, dst)

print("✅ Dataset copied to:", dst)
