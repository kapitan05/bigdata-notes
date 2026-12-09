// Dec 2020, Task 3: Vehicles in HBase via the Java client API (HBase 2.6).
// Compile + run on the VM (no Maven needed, as in lab 5):
//   javac -cp "$(hbase classpath)" VehiclesHBase.java
//   java -Dhadoop.root.logger=WARN,console -cp "$(hbase classpath):." \
//        VehiclesHBase ~/acc_in/Vehicles.csv 2>&1 | tee hbase_log.txt
//
// Table vehicles, key <Accident_Index>#<Vehicle_Reference>, 3 column families:
//   acc = accident link / manoeuvre / impact, veh = vehicle, drv = driver (3 versions)

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

public class VehiclesHBase {
    static final TableName TABLE = TableName.valueOf("vehicles");
    static final byte[] ACC = Bytes.toBytes("acc");
    static final byte[] VEH = Bytes.toBytes("veh");
    static final byte[] DRV = Bytes.toBytes("drv");
    static final int N_ROWS = 5; // >= 3 required

    static byte[] familyOf(String col) {
        String c = col.toLowerCase();
        if (c.contains("driver")) return DRV;
        if (c.startsWith("accident") || c.contains("reference") || c.contains("junction")
                || c.contains("hit_object") || c.contains("skidding") || c.contains("leaving")
                || c.contains("impact") || c.contains("manoeuvre")) return ACC;
        return VEH;
    }

    static void section(String s) {
        System.out.println("\n=============== " + s + " ===============");
    }

    static void print(Result r) {
        StringBuilder sb = new StringBuilder(Bytes.toString(r.getRow())).append(" |");
        for (Cell c : r.rawCells()) {
            sb.append(' ').append(Bytes.toString(CellUtil.cloneFamily(c)))
              .append(':').append(Bytes.toString(CellUtil.cloneQualifier(c)))
              .append('=').append(Bytes.toString(CellUtil.cloneValue(c)));
        }
        System.out.println(sb);
    }

    static void scanPrint(Table t, Scan s) throws Exception {
        int n = 0;
        try (ResultScanner rs = t.getScanner(s)) {
            for (Result r : rs) { print(r); n++; }
        }
        System.out.println("-> " + n + " row(s)");
    }

    public static void main(String[] args) throws Exception {
        String csv = args.length > 0 ? args[0] : "Vehicles.csv";
        Configuration conf = HBaseConfiguration.create();
        try (Connection conn = ConnectionFactory.createConnection(conf);
             Admin admin = conn.getAdmin()) {

            section("1 CREATE TABLE (3 column families)");
            if (admin.tableExists(TABLE)) {
                admin.disableTable(TABLE);
                admin.deleteTable(TABLE);
            }
            admin.createTable(TableDescriptorBuilder.newBuilder(TABLE)
                .setColumnFamily(ColumnFamilyDescriptorBuilder.of(ACC))
                .setColumnFamily(ColumnFamilyDescriptorBuilder.of(VEH))
                .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(DRV)
                    .setMaxVersions(3).build())
                .build());
            System.out.println("created: " + TABLE);

            try (Table t = conn.getTable(TABLE);
                 BufferedReader br = Files.newBufferedReader(Paths.get(csv),
                     StandardCharsets.ISO_8859_1)) {

                section("2 PUT " + N_ROWS + " ROWS FROM CSV");
                String[] header = br.readLine().replace("﻿", "").split(",");
                String ageCol = "Age_of_Driver";
                for (String h : header) if (h.equalsIgnoreCase("age_of_driver")) ageCol = h;
                List<Put> puts = new ArrayList<>();
                String line;
                while ((line = br.readLine()) != null && puts.size() < N_ROWS) {
                    String[] v = line.split(",", -1); // DfT CSV has no quoted commas
                    Put p = new Put(Bytes.toBytes(v[0] + "#" + v[1]));
                    for (int i = 0; i < header.length && i < v.length; i++) {
                        p.addColumn(familyOf(header[i]), Bytes.toBytes(header[i]),
                                    Bytes.toBytes(v[i]));
                    }
                    puts.add(p);
                }
                t.put(puts);
                System.out.println("inserted " + puts.size());

                section("3 FIRST TWO ROWS");
                scanPrint(t, new Scan().setLimit(2));

                section("4 UPDATE FIRST ROW + WHOLE TABLE");
                byte[] first;
                try (ResultScanner rs = t.getScanner(new Scan().setLimit(1))) {
                    first = rs.next().getRow();
                }
                Put u = new Put(first);
                u.addColumn(DRV, Bytes.toBytes(ageCol), Bytes.toBytes("99"));
                u.addColumn(VEH, Bytes.toBytes("updated"), Bytes.toBytes("true"));
                t.put(u);
                System.out.println("updated row " + Bytes.toString(first));
                Get g = new Get(first).readVersions(3).addColumn(DRV, Bytes.toBytes(ageCol));
                for (Cell c : t.get(g).rawCells()) {
                    System.out.println("  version ts=" + c.getTimestamp() + " "
                        + ageCol + "=" + Bytes.toString(CellUtil.cloneValue(c)));
                }
                scanPrint(t, new Scan());
            }
        }
    }
}
