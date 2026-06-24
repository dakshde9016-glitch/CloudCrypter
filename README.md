# Cloud-Stream-Crypt 🚀
### AN ULTRA-Performance, Zero-Disk Remote Ingestion & Encryption Pipeline

[![Python](
https://img.shields.io/badge/Python-3.x-blue.svg)](https://www.python.org/)
[![rclone](
https://img.shields.io/badge/Engine-rclone-orange.svg)](https://rclone.org/)
[![Security](
https://img.shields.io/badge/Privacy-Zero--Knowledge-green.svg)]()

A streamlined pipeline, secure automation script designed to pull large files from remote sources and DDLs, encrypts them on the fly on the RAM, and push them to a cloud vault—without ever downloading a single byte to local physical storage.

Encryption info: Encrypted using NaCl SecretBox which relies on the XSalsa20 stream cipher for encryption and Poly1305 message authentication code (MAC) to ensure data integrity. AES-256 in Encrypt-Mix-Encrypt mode for file names and directory.

Features: • Strict RAM only policy. Since the project is made to run on cloud infrastructure to transfer data from one source to another, the high performance system RAM is leveraged completely eliminating any disk i/o performance issues.
                  • Aside from the high-speed source of google drive which runs on google's reliable backbone it also features an option to source the data from anywhere just by simply putting it's URL.
                  • File viewer: You can see all the files you have encrypted on your crypt remote in a list.
                  • Zero-Disk Footprint: The entire pipeline streams directly through memory. By leveraging Linux shared memory (/dev/shm) for configurations and maximizing sequential RAM buffers (--buffer-size 9728M), data transitions seamlessly from source to destination without touching physical disks.
---

## 🛡️ Privacy & Security First
Security isn't an afterthought in this pipeline; it is the core design principle.

                  • Your cloud provider only sees scrambled, unreadable bits.
 Optional Metadata Blinding: You can instantly toggle filename and directory-structure encryption to keep your entire file layout completely anonymous.
                  • Local In-Memory Obscuring: Passwords and cryptographic salts are obscured directly inside the volatile workspace using automated subprocesses, ensuring plain-text keys are never left exposed.

---

## 🧑‍💻 The Story Behind the Project
I built this project as an **11th-grade student** looking for a way to solve a personal infrastructure headache: moving and encrypting massive data archives across the cloud without destroying my local internet connection and didnt have any storage left in my local system as well.

• It all began as a fun project to automate some tasks over the weekend, but it quickly turned into a powerful tool that can handle big jobs in the cloud. This script works beautifully to handle really LARGE datasets and is perfect for keeping it safe and secure. It can deal with complicated input/output operations, log things that happen at the same time, and protect sensitive information like passwords. Now, it's a great solution for big data migrations and managing datasets in a secure way.
---





---

## 📂 Repository Structure

* rclone_gui_encrypt.ipynb — The complete interactive automation notebook featuring streamlined form fields for painless user configuration.
* CloudCrypt.py

---

## 🚀 How It Works
The pipeline is structured into a logical, 6-step sequential form layout inside Google Colab:
 1. **Environment Setup:** Installs and verifies the rclone binaries and provisions the volatile RAM workspace.
 2. **Source Input:** Configures your target DDL URL or read-only source cloud remote.
 3. **Destination API Handshake:** Integrates secure OAuth2 desktop client credentials for maximum upload speed and security.
 4. **Cryptographic Settings:** Allows you to input your master password, salt, and metadata encryption preferences.
 5. **Runtime Compiler & Test:** Obscures secrets, compiles a clean rclone.conf dynamically in memory, and triggers diagnostic connection checks.
 6. **Pipeline Ignition:** Executes the background streaming process with live, unified bandwidth monitoring.
 7. 

> ⚠️ **Pro-Tip on Progress Tracking:**
> Because this tool decouples the download and upload network phases into a single continuous stream, the progress tracker will hit 100% twice (once for download buffering, once for final upload confirmation). Do not close the session until you see TRANSFER COMPLETE!



---

## ⚙️ Requirements
* A Google Account (to run via Google Colab)
* Google Cloud Console API credentials (OAuth Client ID)
* Destination storage space

## 📝 License
This project is open-source and available under the [MIT License](LICENSE).
