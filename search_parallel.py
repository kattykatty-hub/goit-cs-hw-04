import os
import time
import threading
import multiprocessing
import json
from queue import Queue

FOLDER_PATH = "texts"  # Folder containing .txt files


# === HELPER FUNCTIONS ===
def get_text_files(folder):
    """Collect all .txt files from the specified folder."""
    files = []
    for root, _, filenames in os.walk(folder):
        for name in filenames:
            if name.endswith(".txt"):
                files.append(os.path.join(root, name))
    return files


def search_keywords_in_files(files, keywords, result_dict, lock=None):
    """
    Search for keywords in a list of files.
    Each thread or process calls this function.
    """
    local_result = {k: [] for k in keywords}
    for file in files:
        try:
            with open(file, "r", encoding="utf-8", errors="ignore") as f:
                text = f.read().lower()
                for word in keywords:
                    if word in text:
                        local_result[word].append(file)
        except Exception as e:
            print(f"[Error] Cannot read {file}: {e}")

    # Merge local results with shared dictionary
    if lock:
        with lock:
            for word, paths in local_result.items():
                result_dict[word].extend(paths)
    else:
        for word, paths in local_result.items():
            result_dict[word].extend(paths)


# === THREADING VERSION ===
def threading_version(files, keywords, num_threads=4):
    """Run search using threading."""
    result = {k: [] for k in keywords}
    threads = []
    lock = threading.Lock()
    chunk_size = len(files) // num_threads or 1

    start = time.time()
    for i in range(num_threads):
        chunk = files[i * chunk_size : (i + 1) * chunk_size]
        t = threading.Thread(target=search_keywords_in_files, args=(chunk, keywords, result, lock))
        threads.append(t)
        t.start()

    for t in threads:
        t.join()
    end = time.time()

    print(f"\n[Threading] Execution time: {end - start:.2f} sec\n")
    return result


# === MULTIPROCESSING VERSION ===
def worker_process(files, keywords, queue):
    """Worker function for each process."""
    local_result = {k: [] for k in keywords}
    for file in files:
        try:
            with open(file, "r", encoding="utf-8", errors="ignore") as f:
                text = f.read().lower()
                for word in keywords:
                    if word in text:
                        local_result[word].append(file)
        except Exception as e:
            print(f"[Error] Cannot read {file}: {e}")
    queue.put(local_result)


def multiprocessing_version(files, keywords, num_processes=4):
    """Run search using multiprocessing."""
    processes = []
    queue = multiprocessing.Queue()
    result = {k: [] for k in keywords}
    chunk_size = len(files) // num_processes or 1

    start = time.time()
    for i in range(num_processes):
        chunk = files[i * chunk_size : (i + 1) * chunk_size]
        p = multiprocessing.Process(target=worker_process, args=(chunk, keywords, queue))
        processes.append(p)
        p.start()

    for p in processes:
        p.join()

    # Collect results from all processes
    while not queue.empty():
        local_result = queue.get()
        for word, paths in local_result.items():
            result[word].extend(paths)

    end = time.time()
    print(f"\n[Multiprocessing] Execution time: {end - start:.2f} sec\n")
    return result


# === MAIN CODE ===
if __name__ == "__main__":
    # ✅ Ask for keywords here — runs only in main process
    KEYWORDS = input("Enter keywords separated by commas: ").split(",")
    KEYWORDS = [k.strip().lower() for k in KEYWORDS if k.strip()]

    files = get_text_files(FOLDER_PATH)
    if not files:
        print("❌ No text files found in the specified folder!")
    else:
        print(f"🔍 Found {len(files)} files for analysis.")
        print(f"Searching for keywords: {KEYWORDS}")

        # --- Threading version ---
        result_threads = threading_version(files, KEYWORDS)
        print("Results (threading):")
        for k, v in result_threads.items():
            print(f"{k}: {v}")

        # Save threading results
        with open("results_threading.json", "w", encoding="utf-8") as f:
            json.dump(result_threads, f, ensure_ascii=False, indent=2)

        # --- Multiprocessing version ---
        result_processes = multiprocessing_version(files, KEYWORDS)
        print("Results (multiprocessing):")
        for k, v in result_processes.items():
            print(f"{k}: {v}")

        # Save multiprocessing results
        with open("results_multiprocessing.json", "w", encoding="utf-8") as f:
            json.dump(result_processes, f, ensure_ascii=False, indent=2)

        print("\n✅ Results saved to 'results_threading.json' and 'results_multiprocessing.json'.")
