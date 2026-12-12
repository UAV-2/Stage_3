# Machines used (home network, Windows mobile hotspot 192.168.137.0/24, Wi-Fi)

| Node | IP | Machine | CPU | RAM | OS | Java |
|---|---|---|---|---|---|---|
| C (control) | 192.168.137.1 | HP OMEN 40L desktop GT21 | Intel Core i7-14700K, 20 cores / 28 threads | 32 GB | Windows 11 Home 10.0.26300 | Oracle JDK 21.0.7 |
| N1 | 192.168.137.40 | Samsung Galaxy Book3 750XFG | Intel Core i5-1335U, 10 cores (2P+8E) / 12 threads | 8 GB | Fedora 44, kernel 7.1.7 | Temurin 21.0.13.1 |
| N2 | 192.168.137.133 | MacBook Air (MacBookAir7,2) | Intel Core i5-5350U 1.8 GHz, 2 cores / 4 threads | 8 GB | macOS 12.7.6 | JBR 21.0.6 |
| N3 | 192.168.137.59 | ASUS TUF Gaming F15 FX507ZV4 | Intel Core i7-12700H, 14 cores / 20 threads | 16 GB | Windows 11 Home 10.0.26200 | Temurin 21.0.13.1 |
| N4 | 192.168.137.47 | MacBook Pro (MacBookPro18,1) | Apple M1 Pro, 10 cores (8P+2E) | 16 GB | macOS 26.7.3 | Temurin 25.0.5.1 |

C hosts the hotspot, the gateway, the load generator and the benchmark tools; it also runs a worker in the n3 and n5 configurations.
