# Fly brain skewed join

A two-hop self-join (A to B to C) on the fruit fly brain, measured task by task in Spark. The input is balanced; the output is not.

Demo page: https://ravirs.github.io/fly-brain-skewed-join/

## Run it

Needs Java 17 or later and about 1 GB of disk.

    pip install pyspark==4.0.1
    curl -L -o connections.parquet https://huggingface.co/datasets/SLOP011/flywire-fafb-connectome/resolve/main/connections.parquet
    python src/spark_twohop.py connections.parquet 3
    python src/sweep.py connections.parquet

`src/spark_results.json` holds the results of the 18 runs behind the page. `site/tasks.json` holds the per-task rows for each slider position. `site/neurons.json` holds each neuron's position, inputs and outputs.

## Data and credit

FlyWire connectome release 783, CC BY 4.0 (https://doi.org/10.5281/zenodo.10676866). Dorkenwald et al. 2024, https://doi.org/10.1038/s41586-024-07558-y. Neuron types and positions: Schlegel et al. 2024, https://doi.org/10.1038/s41586-024-07686-5. Filtered to five or more synapses, joined and redrawn here.

The code is MIT licensed. The data files keep their CC BY 4.0 license.
