# PySpark

This repository collection demonstrates the use of **PySpark RDDs, DataFrames, SQL, and Streaming** for distributed data processing, analysis, and recommendation tasks.

- **RDD Transformations & Actions:**  
  Explored Spark’s core API through operations like `distinct`, `sample`, `union`, `join`, `sortBy`, and `groupBy`, along with actions such as `first`, `take`, and `count`.

- **DataFrame Analysis (Adult Dataset):**  
  Performed demographic analysis to calculate gender ratios, income-based filters, and education statistics using DataFrame and SQL transformations.

- **Structured Streaming:**  
  Implemented a live word count application reading text from a socket stream, measured batch latency and throughput, and analyzed Spark’s micro-batch behavior.

- **User–Artist Recommendation System:**  
  Built a collaborative filtering model using user–artist playcount data. Cleaned aliases, normalized playcounts, computed Pearson correlations, and recommended new artists to users.

- **Text Shingling (Document Similarity):**  
  Processed multiple literary and legal texts to compute distinct character-level shingles (`k=5` and `k=9`), illustrating scalable text similarity analysis.

Overall, this repository highlights the versatility of **PySpark** in handling batch, streaming, and analytical workloads across diverse datasets.

# PySpark Transformations & Actions

### Transformations
- **distinct()** – Removes duplicate elements from an RDD.  
- **sample()** – Returns a random subset of the RDD based on a given fraction.  
- **union()** – Combines two RDDs (includes duplicates).  
- **join()** – Merges two key-value RDDs on matching keys.  
- **sortBy()** – Sorts elements based on a custom function or key.  
- **groupBy()** – Groups elements by a given function or criterion.

### Actions
- **first()** – Retrieves the first element of the RDD.  
- **take(n)** – Returns the first *n* elements.  
- **count()** – Counts the total number of elements.


# PySpark SQL — Adult Dataset Analysis

### Setup
- Used `SparkSession` with `pyspark.sql` and `functions` modules.
- Loaded `adult.data` file without headers and renamed all columns.

### Part A — Data Preparation
- Loaded dataset into a DataFrame and assigned meaningful column names.
- Verified data with `.show()` and `.count()`.

### Part B — Gender & Marital Analysis
- Counted number of males and females using `groupBy("sex").count()`.
- Counted people in each marital-status category (7 total).
- Added column `is_male` (1 if Male, else 0).
- Computed average `is_male` per marital-status to find male ratio in each group.

### Part C — Female Income & Work Hours
- Filtered only females with `filter(col('sex') == 'Female')`.
- Selected `hours-per-week`, `income`, `native-country`.
- Filtered for income `>50K`.
- Cast hours-per-week to integer and computed average per native-country (34 total).

### Part D — Education vs Income
- Selected `income`, `education`, `education-num`.
- Cast `education-num` to integer.
- Built dictionary mapping `education-num` → `education`.
- Defined UDF `get_education_udf` to map education levels.
- Grouped by income and computed:
  - **highest_education** — max `education-num`
  - **lowest_education** — min `education-num`
- Displayed final summary with both education extremes per income group.


# PySpark Structured Streaming — Network Word Count

### Setup
- Implemented `structured_network_wordcount.py` using `SparkSession` and `pyspark.sql.functions`.
- The stream reads text input via socket connection (`readStream.format("socket")`).
- Lines are split into words, word lengths computed, and grouped for count and average length.

### Part A — Single Sentence Test
- Command: `echo "A small step for a man, a giant leap for mankind ." > fifo`
- Spark processed input and displayed word counts after **~14.75 s**.
- No trigger interval set → default **continuous micro-batch** execution.

### Part B — Continuous Stream Tests
- Command: `yes "k thx bai bai" | head -n 10000 > fifo`
  - Processed in **2 batches / 31 s**, throughput ≈ **33 548 bytes/s**.
- Command: `yes "k thx bai bai" | head -n 50000 > fifo`
  - Processed in **2 batches / 42 s**, throughput ≈ **123 810 bytes/s**.
- Observed that larger input increased total time slightly (due to task-size buffering).

### Part C — Verification
- Re-ran single-sentence case → **1 batch / 15 s**.
- Verified correctness by matching word counts and grouping by word length.

### Part D — Result Export
- Stream ran for **2 batches** and saved final output as CSV.
- Computed **average word length = 4.418 characters**.

# PySpark User–Artist Recommendation System

### Setup
- Built with `SparkSession` and `pyspark.sql.functions`.
- Input files:
  - `user_artist_data_small.txt` — user, artist, and playcount data.
  - `artist_alias_small.txt` — mapping of incorrect artist IDs to correct ones.

### Data Cleaning
- Loaded both datasets into DataFrames.
- Replaced incorrect artist IDs using left join on alias table.
- Created `cleaned_user_artist_df` with consistent artist IDs and playcounts.

### Normalization
- Computed each user’s mean playcount.
- Centered all playcounts around their mean to form `normalized_user_artist_df`.
- Normalization prepares data for Pearson correlation (mean-centered similarity).

### User Pairing & Similarity
- Paired users who listened to the same artist (`user_user_df`).
- Computed Pearson correlation components:
  - Numerator: product of normalized playcounts.
  - Denominators: sum of squared normalized playcounts.
- Aggregated by user pairs `(u1, u2)` to calculate final Pearson similarity.

### Top-k Similar Users
- Defined `get_top_k_similar_users(user_id, k, pearson_similarity_df)`  
  → Returns top *k* users most correlated with the target user.

### Personalized User Example
- Defined favorite artists for new user **S (user_id = 11111)**:  
  Eminem (930), Beyoncé (1261311), Fatlip (1034256), Aurora (1065612), Red Tape (1067862).
- Created new DataFrame for this user and normalized playcounts.

### Pearson for New User
- Calculated similarity between new user and all others using the same Pearson method.
- Generated top-10 most similar users (`top_ten_similar_S`).

### Artist Recommendation
- Function `recommend_artists(user_id, top_k_similar_users_df, user_artist_df, k)`:
  - Excludes artists the user already listened to.
  - Aggregates playcounts from similar users.
  - Returns top *k* artist recommendations ranked by total playcount.

# PySpark Text Shingling Analysis

### Documents
For this exercise, we analyzed the following texts:

- *A Doll's House* — https://www.gutenberg.org/ebooks/2542  
- *Dracula* — https://www.gutenberg.org/ebooks/345  
- *Du côté de chez Swann* — https://www.gutenberg.org/ebooks/2650  
- *Grundgesetz* — https://gg.docpatch.org/  
- *Romeo and Juliet* — https://www.gutenberg.org/ebooks/1513  
- *The Communist Manifesto* — https://www.gutenberg.org/ebooks/61  
- *The Constitution of the United States* — https://www.gutenberg.org/ebooks/5  
- *The Donovan Chance* — https://www.gutenberg.org/ebooks/74848  
- *The Rámáyan of Válmíki* — https://www.gutenberg.org/ebooks/24869  
- *Twenty Years After* — https://www.gutenberg.org/ebooks/1259  

---

### Setup
- Implemented with `SparkSession` in local mode (`local[*]`).
- Folder `books/` contains all text files.
- Each file was read with `spark.read.text()`.
- Redundant spaces were removed using regex (`re.sub(r'\s+', ' ', text)`).

---

### Processing Steps
1. **Text Loading**  
   Combined all lines from each text file into a single string.  
   Created a DataFrame with columns:  
   `document_name`, `full_text`.

2. **Shingle Generation**  
   Defined UDF `generate_shingles(text, k)` to compute number of distinct character-level shingles (substrings of length *k*).

3. **Computation**  
   - Applied UDF for `k = 5` and `k = 9`.  
   - Added results as new columns: `shingles_k5`, `shingles_k9`.
   
### Summary
- Compared shingle counts across multiple literary and legal texts.  
- Larger *k* (9-shingles) captures more contextual uniqueness, reducing overlap.  
- Demonstrates how Spark can efficiently handle large-scale text similarity preprocessing.