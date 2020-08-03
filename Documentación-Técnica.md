
***
En el siguiente documento se dará a explicar cada una de las sentencias a utilizar para la realización de un análisis con lo que respecta a los datos del csv que se encuentra en el [INEC](https://www.ecuadorencifras.gob.ec/empleo-diciembre-2019/) dado por el docente de la materia de Programación Avanzada, en el se utilizará Databricks como un espacio de trabajo, basado en Apache Spark, que se define como un motor de análisis unificado para el procesamiento de datos a gran escala.

## Estructura del esquema a utilizar en el DataFrame

Para la creación de la estructura del  DataFrame, primeramente se debe importar la librería `org.apache.spark.sql.types._` con la finalidad de que nos permita darle a cada columna el nombre deseado, el tipo de dato y si queremos que en esta variable existan nulos o no.

Teniendo esto en cuenta ahora se procede a guardar en una variable myDataSchema el esquema del data, en donde en primer lugar se ara el llamado a  `StructType()` la cual es una colección de `StructField` que trabaja dentro de un `Array` y que define el nombre de la columna, el tipo de dato y un apartado de tipo boleano para especificar si el campo puede ser anulable o no, en donde para este apartado la palabra reservada true dará a conocer que si habrán datos nulos y false lo contrario.
   
```scala
import org.apache.spark.sql.types._
val myDataSchema = StructType(
    Array(
        StructField("id_persona", DecimalType(26, 0), true), 
        StructField("anio", IntegerType, true), 
        StructField("mes", IntegerType, true), 
        StructField("provincia", IntegerType, true), 
        StructField("canton", IntegerType, true), 
        StructField("area", StringType, true), 
        StructField("genero", StringType, true), 
        StructField("edad", IntegerType, true), 
        StructField("estado_civil", StringType, true), 
        StructField("nivel_de_instruccion", StringType, true), 
        StructField("etnia", StringType, true), 
        StructField("ingreso_laboral", IntegerType, true), 
        StructField("condicion_actividad", StringType, true), 
        StructField("sectorizacion", StringType, true), 
        StructField("grupo_ocupacion", StringType, true), 
        StructField("rama_actividad", StringType, true), 
        StructField("factor_expansion", DoubleType, true)
    ));
```
## Creación y lectura del DataFrame

Una vez ya creada la estructura de nuestro data se procede a guardar dentro de una variable `data` la carga y lectura de nuestro archivo, en donde en primer instancia esta va ser de tipo objeto `spark` la cual con la ayuda de las funciones se ira configurando la forma del nuevo data y estas funciones son: `.read` que servirá para leer el archivo, `.schema` que permitirá darle al nuevo data la estructura creada anteriormente, `.option` se utilizará para dar configuraciones mas detalladas como el delimitador y si queremos que contenga el encabezado, en este apartado nos ayudaremos con datos booleanos y por último el `.csv` tendrá la dirección del archivo el cual ya a sido importado anteriormente a Databricks.

```scala
val data = spark
  .read
  .schema(myDataSchema)
  .option("header", "true")
  .option("delimiter", "\t")
  .csv("/FileStore/tables/Datos_ENEMDU_PEA_v2.csv");
```
Por último, para demostrar que se han cargado correctamente todos los datos se hace un `.count()` al data, ya que esta función permite hacer un conteo de los datos que se especifica antes del punto.

```scala
println($"TOTAL DE DATOS = ${data.count}")
```
En el código se puede observar un `println` la cual lleva un mensaje del total de datos encontrados en el data. 

## Datos Outliers

En este apartado con la ayuda de una consulta sql se busca en la columna `ingreso_laboral` si existen datos nulos, en donde en primer lugar se crea una vista temporal `.createOrReplaceTempView()` del data  con el nombre de "AnalisisSQL1".

```scala
data.createOrReplaceTempView("AnalisisSQL1")
```
Y ya una vez obtenida la vista se realiza la consulta SQL en donde dentro del `SELECT` se seleccionará la columna `ingreso_laboral` y se le pide que haga un `COUNT()` de todos los datos y a este apartado se le da una alias llamado "total", con la finalidad de que muestre este nombre y la visualización de la consulta; dentro de `FROM` se hace una llamada a la vista ya creada y a continuación se realiza un `GROUP BY` de `ingreso_laboral`, en donde para culminar se ordena con la ayuda de la función `ORDER BY` de mayor a menor el conteo de los datos y se presenta con `.show()` los resultados, en este caso solo se pide los 4 ingresos mas altos.       

```scala
spark.sql("""
  SELECT ingreso_laboral, COUNT(*) total
  FROM AnalisisSQL1
  GROUP BY ingreso_laboral
  ORDER BY COUNT(*) DESC
""").show(4)
```

"imgen ingreso_laboral"

Como podemos observar en la consulta, si existen datos nulos por lo que se procede a eliminar todas las filas del data en donde `ingreso_laboral` sea nulo. Para esto se crea una variable que guardará un nuevo data en donde se selecciona solamente aquellas columnas con las que se trabajará el resto del análisis en donde con la ayuda del `.where()` y del `.isNotNull`se especifica el `ingreso_laboral` no sea nulo.

```scala
val newData = data.select("id_persona", "anio", "area", "genero", "etnia", "ingreso_laboral", "grupo_ocupacion", "rama_actividad").where($"ingreso_laboral".isNotNull)
``` 
Una vez obtenida el nuevo data `newData`, se procede a través de una consulta SQL que tiene una nueva vista temporal del data obtenido recientemente, sobre el `ingreso_laboral` con la finalidad de realizarle un `.summary()` y un `.show()` para que presente la probabilidad con la que aparecen los valores y cual es el máximo y mínimo dentro de esta columna.

```scala
newData.createOrReplaceTempView("AnalisisSQL2")
spark.sql("""
  SELECT ingreso_laboral
  FROM AnalisisSQL2
""").summary().show
```
"imagen summay_ingreso"

A continuación se procede a dividir los valores de `ingreso_laboral` en rangos para lo cual primeramente se crea y se guarda en una variable `cantValoresRangos` una colección  , luego se crea una variable `minValor` que contiene el valor mínimo y `maxValor` que contiene el valor máximo, los cuales se pueden observar en la visualización realizada anteriormente. La variable `bins` contiene la cantidad de rangos, la variable `rango` en cambio tendrá hasta que dato se va a guardar en una colección a través de una operación. `minCount` guardará el valor de la variable `minValor` y `maxCount` en cambio el valor de la variable rango. Por último dentro de un `while` con la condición de que el `minCount` sea menor a `maxValor` se irá contando cuantos datos existen dentro de este rango, este proceso se ira realizando para cada rango y se procede a presentar el valor guardado en cada uno de los rangos.  

```scala
val cantValoresRangos = scala.collection.mutable.ListBuffer[Long]()
val minValor = 0.0
val maxValor = 146030
val bins = 5.0
val rango = (maxValor - minValor) / bins
var minCount = minValor
var maxCount = rango
while (minCount < maxValor) {
  val valoresRango = newData.where($"ingreso_laboral".between(minCount, maxCount))
  cantValoresRangos.+=(valoresRango.count())
  minCount = maxCount
  maxCount += rango
}
println("Valores en diferentes rangos: ")
cantValoresRangos.foreach(println)
```
### Calculo de la media y la desviación estándar 

Antes de realizar los cálculos se debe importar la librería `import org.apache.spark.sql.functions._`, con la finalidad de que permita usar las diferentes funciones de `scala`.

Una vez ya obtenida la importación de la librería se crea una variable `avg` que guardará la media del ingreso laboral total, en donde primeramente llamamos al data `newData` y dentro  de un `.select()` se realiza la función `mean` de la columna `ingreso_laboral` con la finalidad de obtener el promedio, y para finalizar esta operación se utiliza el `.first()` y el `asInstanceOf[Double]` para que nos presente el resultado en formato decimal.

```scala
val avg = newData.select(mean("ingreso_laboral")).first()(0).asInstanceOf[Double]
```
Para la siguiente consulta se crea una variable `stdDev`  y utiliza las mismas funciones a exepción del `mean` que se reemplaza por `stddev` que permite obtener la desviación estándar. 

```scala
val stdDev = newData.select(stddev("ingreso_laboral")).first()(0).asInstanceOf[Double]
```
Con la ayuda de la media `avg` y a desviación estándar `stdDev` se calcula los límites de los valores de la columna `ingreso_laboral`, en donde el limite inferior `limInferior` guardará el valor calculado con la operación `avg - 3 * stdDev` y la variable `limSuperior` en cambio guardará el resultado de la operación `avg + 3 * stdDev`. En donde ya se puede dar una idea que los valores menores obtenidos al límite inferior y los mayores al limite superior vienen a ser los datos "Outliers" o en otras palabras "Valores excesivos", que afectan al análisis que se va a realizar.   

```scala
val limInferior = avg - 3 * stdDev
val limSuperior = avg + 3 * stdDev
```

Con lo dicho anteriormente y para comprobar se guarda en una variable `valInferiorAllimInferior` un filtro en donde con la ayuda de un `.where()` se filtra aquellos valores del data `newData` en donde el ingreso laboral sea menor al limite inferior `limInferior`. 

```scala
val valInferiorAllimInferior = newData.where($"ingreso_laboral" < limInferior)
```
Con la ayuda de una consulta SQL la cual tiene una vista temporal de la variable creada anteriormente, se hace un `SELECT` de todas las columnas que se encuentran en la vista creada y se realiza un `.describe()` y un `.show()` fuera de esta con la finalidad de saber cuantos datos son menores al limite inferior.  

```scala
valInferiorAllimInferior.createOrReplaceTempView("AnalisisSQL3")
spark.sql("""
  SELECT *
  FROM AnalisisSQL3
""").describe().show
```
Igual que la anterior consulta se guarda en una variable `valMayorAllimSuperior` todos los datos en donde `ingreso_laboral` sea mayor al limite superior `limSuperior`.

```scala
val valMayorAllimSuperior = newData.where($"ingreso_laboral" > limSuperior)
```
Se procede a presentar cuantos datos hay por encima del limite superior, en donde se realiza la misma consulta SQL realizada para el limite inferior, pero lo único que cambia es la vista temporal la cual apunta a `valMayorAllimSuperior`.

```scala
valMayorAllimSuperior.createOrReplaceTempView("AnalisisSQL4")
spark.sql("""
  SELECT *
  FROM AnalisisSQL4
""").describe().show
```

## Data sin Outliers

A continuación se guarda en una variable `newDataSinOutliers` solamente los datos que tienen en la columna `ingreso_laboral` los valores que se encuentran entre el límite superior e inferior, ya que como lo dicho anteriormente los datos que no se encuentren entre estos limites se consideran datos "Outliers" y se eliminarían.    

```scala
val newDataSinOutliers = newData.where($"ingreso_laboral" > limInferior && $"ingreso_laboral" < limSuperior)
```

# Documentación de código trabajado en Databricks

Con la ayuda de una consulta SQL y generando una vista temporal del nuevo data `newData` para proceder a hacer un `SELECT` de la columna `ingreso_laboral` y un `FROM` de la vista temporal creada para luego con un `.summary()` para revisar de que los valores obtenidos sean reales.

```scala
newDataSinOutliers.createOrReplaceTempView("AnalisisSQL5")
spark.sql("""
  SELECT ingreso_laboral
  FROM AnalisisSQL5
""").summary().show
```

Teniendo en cuenta que la data ya no tiene datos outliers para proceder con el análisis propuesto se procede a realizar una consulta SQL con la previa vista temporal ya echa. Se realiza un `SELECT` de la columna `etnia` y un `COUNT` de la misma para saber cuales son las etnias mas nombradas en la data. Para una mejor vista de los datos se procede a realizar un `GROUP BY` de la columna `etnia` para luego aplicar un `ORDER BY COUNT(*) DESC` para que se muestren ordenados las etnias desde la más nombrada a la menor.

```scala
spark.sql("""
  SELECT etnia, COUNT(*) total
  FROM AnalisisSQL5
  GROUP BY etnia
  ORDER BY COUNT(*) DESC
""").show
```

"imagen etnia"

### 1.Cuantos son los hombres y mujeres que hay en cada una de las 2 primeras etnias mas nombradas en cada año

En la consulta previa de SQL ya se sabe el orden de las etnias mas nombradas y para el análisis se necesita de las 2 primeras que llegan a ser la **Mestiza** e **Indígena**. Se procede a guardar en 2 variables diferentes cada una de las etnias ya mencionadas con la ayuda de un `.where()`que hace referencia a la columna `etnia` y con la ayuda del **===** se establece si es que pertenece ya sea a `$"etnia" === "6 - Mestizo"` o `$"etnia" === "1 - Indígena"` para guardar en su respectiva variable.
 
```scala
val dataEtniaMas1 = newDataSinOutliers.where($"etnia" === "6 - Mestizo")
val dataEtniaMas2 = newDataSinOutliers.where($"etnia" === "1 - Indígena")
```

Para proceder con la consulta en una variable `dataGeneroMestizos` se realiza un `.pivot()` de la columna `genero` para que saque los únicos valores que contenga además se realiza un `groupBy()`y un `orderBy()` de la columna `anio` para que agrupe y ordene mediante un `.count()` de la data "Mestizos"

```scala
val dataGeneroMestizos = dataEtniaMas1.groupBy("anio").pivot("genero").count().orderBy("anio")
```
Teniendo en cuenta la anterior consulta se procede a guardar dentro de la variable `dataGeneroIndigenas` la misma consulta anteriormente generada pero para la data de los "Indígenas"

```scala
val dataGeneroIndigenas = dataEtniaMas2.groupBy("anio").pivot("genero").count().orderBy("anio")
```

Para lo siguiente, con las consultas resueltas se procede a realizar en algunos casos el uso de la función `display()` para la visualización en gráficas.

### 2.Cuantos hombres y mujeres hay en el área urbana y rural de cada una de las 2 etnias. 

Para ayudar en la respuesta a la siguiente pregunta mediante una consulta SQL se realiza un `SELECT DISTINC` de la columna `area` para sacar cuales son los únicos valores que posee esta. 

```scala
spark.sql("""
    SELECT DISTINCT area
    FROM AnalisisSQL1
""").show
```

"imagen area"

Con respecto a la anterior consulta SQL y como se puede visualizar en la imagen se procede a responder lo que dice la pregunta con un `.pivot()` de la columna `genero`, en este caso un `groupBy()` y un `.orderBy()` de la columna `area` para que agrupe y ordene por esta en los que se refiere a los "Mestizos".

```scala
val dataAreaMestizos = dataEtniaMas1.groupBy("area").pivot("genero").count().orderBy("area")
```

Para seguir contestando la pregunta mencionada se procede a realizar lo mismo que la anterior consulta pero esta vez con la data que involucra a los "Indígenas" 

```scala
val dataAreaIndigenas = dataEtniaMas2.groupBy("area").pivot("genero").count().orderBy("area")
```

### 3.Cual es el valor promedio de ingreso que ganan los hombres y mujeres del área urbana y rural de cada una de las 2 etnias mas nombradas

Con la data de los "Mestizos" y para conocer el promedio de ingreso se realiza lo mismo que se a estado utilizando un `.pivote()`, `groupBy`, `orderBy()` pero en este caso se realiza un `.avg()` a la columna `ingreso_laboral` para que se muestre después el promedio de hombres y mujeres de esta.  

```scala
val dataIngresoAvgMestizos = dataEtniaMas1.groupBy("area").pivot("genero").avg("ingreso_laboral").orderBy("area")
```
Continuando con la respuesta a la pregunta se realiza lo mismo que la anterior consulta pero esta vez que apunte a la data de los "Indígenas"

```scala
val dataIngresoAvgIndigenas = dataEtniaMas2.groupBy("area").pivot("genero").avg("ingreso_laboral").orderBy("area")
```

### 4.Cual es la ocupación mas nombrada entre los hombres y mujeres de las 2 etnias en el área urbana y rural


  

 










