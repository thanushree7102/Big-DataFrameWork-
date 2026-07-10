# 🌐 Web Server Log Analytics using PySpark

## 📌 Project Overview

Web Server Log Analytics using PySpark is a Big Data project that processes and analyzes large-scale web server log files using Apache Spark. The project demonstrates how distributed computing can efficiently analyze millions of HTTP requests, identify traffic patterns, detect suspicious activities, and generate meaningful insights through data visualization.

The system processes a **5 GB NASA Web Server Log dataset containing over 65.5 million log records** using PySpark and generates multiple analytical reports and visualizations.

---

## 🚀 Features

- Large-scale log processing using Apache PySpark
- Efficient parsing of Apache web server log files
- Data cleaning and preprocessing
- Feature engineering for time-based analysis
- HTTP method analysis
- HTTP status code analysis
- Hourly traffic analysis
- Top active IP address detection
- Most visited URL analysis
- Error analysis (4xx & 5xx)
- Suspicious request detection
- Interactive Live Dashboard (Matplotlib)
- Export analytical results as CSV files

---

## 📊 Dataset

**Dataset Name:**
NASA HTTP Web Server Logs

**Dataset Size**
- 5 GB

**Total Records**
- 65,590,503 log entries

**Log Format**
Apache Combined Log Format

Each log contains:

- IP Address
- Timestamp
- HTTP Method
- URL
- Status Code
- Response Size (Bytes)

---

## 🛠 Technologies Used

- Python 3
- Apache PySpark
- Google Colab
- Google Drive
- Pandas
- Matplotlib
- Regular Expressions (Regex)
- Stream Processing Concepts

---

## 📂 Project Structure

```
Web_Server_Log_Analytics/
│
├── BDF_Web_Server_Log.ipynb
├── live_dashboard.py
├── BDF_Report.pdf
├── BIG DATA FRAME WORK_Dataset.pdf
├── README.md
```

---

## ⚙ Installation

### Clone Repository

```bash
git clone https://github.com/yourusername/Web-Server-Log-Analytics.git
```

Move into the project folder

```bash
cd Web-Server-Log-Analytics
```

Install required libraries

```bash
pip install pyspark
pip install matplotlib
pip install pandas
pip install numpy
```

---

## ▶ Running the Project

### Step 1

Open

```
BDF_Web_Server_Log.ipynb
```

### Step 2

Upload or mount the NASA Web Server Log dataset.

### Step 3

Run all notebook cells sequentially.

### Step 4

The notebook will

- Load the dataset
- Parse log entries
- Clean the data
- Generate features
- Perform analytics
- Save CSV outputs
- Generate visualization charts

---

## 📈 Analysis Performed

The project performs the following analyses:

- Overall Traffic Summary
- HTTP Method Distribution
- HTTP Status Code Distribution
- Hourly Traffic Pattern
- Top Active IP Addresses
- Top Requested URLs
- Error Analysis
- Suspicious Request Detection

---

## 📊 Live Dashboard

The project includes a Python dashboard:

```
live_dashboard.py
```

Dashboard Features

- Total Requests
- Error Rate
- Suspicious Requests
- HTTP Method Distribution
- Hourly Traffic Graph
- Status Code Distribution
- Top IP Addresses
- Top URLs
- Normal vs Suspicious Traffic

---

## 📁 Output

The project generates

- CSV files
- Traffic reports
- Status code reports
- URL analysis
- IP analysis
- Error reports
- Suspicious request reports
- PNG visualizations

---

## 📌 Key Insights

- Processed over **65 million** web server log records.
- Identified HTTP traffic patterns and peak activity periods.
- Detected suspicious requests targeting sensitive URLs such as:
  - /.env
  - /admin
  - /wp-login.php
  - /phpmyadmin
  - /../etc/passwd
- Identified top active IP addresses and error-prone endpoints.
- Generated visual analytics for better monitoring and decision-making.

---

## 📸 Visualizations

The project generates visualizations including:

- HTTP Method Distribution
- HTTP Status Distribution
- Hourly Traffic Analysis
- Top URLs
- Top IP Addresses
- Suspicious Traffic Distribution

---

## 🔮 Future Enhancements

- Real-time log streaming using Apache Kafka
- Spark Structured Streaming
- Interactive dashboard using Streamlit
- Grafana integration
- Machine Learning-based anomaly detection
- Cloud deployment on AWS or Azure


---

## 📚 References

- Apache Spark Documentation
- Apache PySpark Documentation
- NASA HTTP Web Server Log Dataset
- Matplotlib Documentation
- Google Colab Documentation



## ⭐ Acknowledgements

Special thanks to the faculty of **Vidyashilp University** for their guidance and support throughout this project.
