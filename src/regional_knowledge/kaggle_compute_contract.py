"""Existing durable compute lease shared by host and notebook transport."""
JOB_SECONDS = 180

# The exact original-page renderer is bounded separately from ordinary reads.
# Its PDF/DjVu input is already resident in Kaggle; it does not use a PG
# connection or perform a BGE forward. Keep the existing eight-read reserve
# for ordinary indexed search/knowledge reads.
MAX_PARALLEL_ORIGINAL_PAGE_READS = 22
MAX_PARALLEL_OTHER_READS = 8
MAX_PARALLEL_READS = MAX_PARALLEL_ORIGINAL_PAGE_READS + MAX_PARALLEL_OTHER_READS
MAX_PARALLEL_RESOURCE_RELEASES = MAX_PARALLEL_READS + 1  # one document claim may finish beside the reads
