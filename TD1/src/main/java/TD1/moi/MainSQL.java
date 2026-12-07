package TD1.moi;

import static TD1.moi.utils.Utils.downloadIfAbsent;

import java.io.File;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.*;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;

public class MainSQL {

	// télécharge le fichier ; si le serveur est injoignable, on garde la copie locale
	private static void download(String url, File dest) throws Exception {
		try {
			downloadIfAbsent(new URI(url).toURL(), dest);
		} catch (Exception x) {
			if (!dest.exists()) throw x;
			System.out.println("Téléchargement impossible (" + x.getClass().getSimpleName() + "), copie locale utilisée : " + dest);
		}
	}

	public static void main(String[] args) throws Exception {

		long start = System.currentTimeMillis();
		SparkSession.Builder builder = SparkSession.builder().appName("ghg-sql");

		String master = System.getProperty("spark.master");
		if (master == null || master.trim().length() == 0) {
			System.out.println("No master found ; running locally");
			builder.master("local[*]").config("spark.driver.host", "127.0.0.1");
		} else {
			System.out.println("Master found to be " + master);
		}

		String source = MainSQL.class.getProtectionDomain().getCodeSource().getLocation().getPath();
		if (source.endsWith(".jar")) {
			builder.config("spark.jars", source);
		}

		File fileData = new File("ghg.csv");
		File fileContinents = new File("continents.txt");
		download("https://svn.ensisa.uha.fr/bd/co2/owid-co2-data.csv", fileData);
		download("https://svn.ensisa.uha.fr/bd/co2/continents.txt", fileContinents);

		Map<String, String> continentsMap = Main.loadContinents(fileContinents);

		try (SparkSession spark = builder.getOrCreate()) {
			spark.sparkContext().setLogLevel("WARN");

			// données : tout en texte, on parse nous-mêmes comme dans Main
			Dataset<Row> raw = spark.read().format("csv")
				.option("sep", ",")
				.option("header", "true")
				.option("encoding", "UTF-8")
				.load(fileData.getAbsolutePath());

			// table (nom de pays ou code ISO) -> continent
			List<Row> rows = continentsMap.entrySet().stream()
				.map(e -> RowFactory.create(e.getKey(), e.getValue()))
				.collect(Collectors.toList());
			Dataset<Row> continents = spark.createDataFrame(rows, DataTypes.createStructType(new StructField[] {
				DataTypes.createStructField("k", DataTypes.StringType, false),
				DataTypes.createStructField("continent", DataTypes.StringType, false),
			}));
			// petite table diffusée à chaque executor (équivalent de la broadcast variable)
			Dataset<Row> byName = broadcast(continents.withColumnRenamed("continent", "contName"));
			Dataset<Row> byIso = broadcast(continents.withColumnRenamed("k", "kIso").withColumnRenamed("continent", "contIso"));

			// GES : exactement 3 décimales -> entier
			Column ghg = when(col("total_ghg").rlike("^-?[0-9]+\\.[0-9]{3}$"),
				regexp_replace(col("total_ghg"), "\\.", "").cast("int"));
			// PIB : entier en millions (partie entière sans les 6 derniers chiffres)
			Column gdpInt = split(col("gdp"), "\\.").getItem(0);
			Column gdp = when(length(gdpInt).gt(6), gdpInt.substr(lit(1), length(gdpInt).minus(6)).cast("int"));

			// (continent, pays, année, découplage), uniquement 2018 et 2022
			Dataset<Row> decoupling = raw
				.where(col("year").isin("2018", "2022"))
				.where(trim(col("country")).notEqual("").and(col("total_ghg").isNotNull()).and(col("gdp").isNotNull()))
				.select(col("country"), col("iso_code"), col("year"), ghg.as("ghg"), gdp.as("gdp"))
				.where(col("ghg").gt(0).and(col("gdp").gt(0)))
				.select(col("country"), col("iso_code"), col("year"),
					col("gdp").cast("long").multiply(1000).divide(col("ghg")).cast("long").as("ratio"))
				.join(byName, trim(col("country")).equalTo(col("k")), "left")
				.join(byIso, trim(col("iso_code")).equalTo(col("kIso")), "left")
				.select(coalesce(col("contName"), col("contIso")).as("continent"), col("country"), col("year"), col("ratio"))
				// continent inconnu (null) ou découplage invalide -> écarté
				.where(col("continent").isNotNull().and(col("ratio").gt(0)));

			// pays présents en 2018 ET en 2022, avec leur amélioration en %
			Dataset<Row> improvement = decoupling
				.groupBy(col("continent"), col("country"))
				.agg(
					max(when(col("year").equalTo("2018"), col("ratio")).otherwise(0L)).as("d2018"),
					max(when(col("year").equalTo("2022"), col("ratio")).otherwise(0L)).as("d2022"))
				.where(col("d2018").gt(0).and(col("d2022").gt(0)))
				.withColumn("impr", col("d2022").minus(col("d2018")).multiply(100).divide(col("d2018")).cast("long"));

			// meilleur pays par continent (max sur une fenêtre par continent, comme dans le cours)
			Dataset<Row> result = improvement
				.withColumn("maxImpr", max(col("impr")).over(Window.partitionBy(col("continent"))))
				.where(col("impr").equalTo(col("maxImpr")))
				.select(col("continent"), col("country"), col("d2018"), col("d2022"), col("impr"))
				.orderBy(col("continent"));

			System.out.println();
			System.out.printf("%-15s | %-20s | %-15s | %-15s | %s%n",
				"Continent", "Pays", "Découplage 2018", "Découplage 2022", "Amélioration (%)");
			System.out.println("-".repeat(95));

			result.collectAsList() // seule action
				.forEach(r -> System.out.printf("%-15s | %-20s | %-15d | %-15d | %+d%n",
					r.getString(0), r.getString(1), r.getLong(2), r.getLong(3), r.getLong(4)));
		}

		long s = (System.currentTimeMillis() - start) / 1000;
		System.out.println("Analysis completed in " + String.format("%d:%02d:%02d", s / 3600, (s % 3600) / 60, s % 60));
	}
}
