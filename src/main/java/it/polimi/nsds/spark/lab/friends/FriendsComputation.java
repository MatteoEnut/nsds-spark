package it.polimi.nsds.spark.lab.friends;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.Console;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.col;

/**
 * Implement an iterative algorithm that implements the transitive closure of friends
 * (people that are friends of friends of ... of my friends).
 *
 * Set the value of the flag useCache to see the effects of caching.
 */
public class FriendsComputation {
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {
        final String master = args.length > 0 ? args[0] : "local[4]";
        final String filePath = args.length > 1 ? args[1] : "./";
        final String appName = useCache ? "FriendsCache" : "FriendsNoCache";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");

        final List<StructField> fields = new ArrayList<>();
        fields.add(DataTypes.createStructField("person", DataTypes.StringType, false));
        fields.add(DataTypes.createStructField("friend", DataTypes.StringType, false));
        final StructType schema = DataTypes.createStructType(fields);

        final Dataset<Row> input = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(schema)
                .csv(filePath + "files/friends/friends.csv");

        long newRows = 1;
        int iteration = 0;

        Dataset<Row> newInput = input;
        Dataset<Row> transitiveTable = input;

        while (newRows > 0) {

            final Dataset<Row> inputAlias1 = newInput.as("a");
            final Dataset<Row> inputAlias2 = transitiveTable.as("b");

            transitiveTable = inputAlias1
                    .join(inputAlias2, col("a.friend").equalTo(col("b.person")), "inner")
                    .select(col("a.person"), col("b.friend"))
                    .except(newInput);

            newInput = newInput.union(transitiveTable);
            //newInput = newInput.cache();
            newRows = transitiveTable.count();

            transitiveTable.show();
            iteration++;
        }

        System.out.println("Number iterations: " + iteration);
        newInput.show();

        spark.close();
    }
}
