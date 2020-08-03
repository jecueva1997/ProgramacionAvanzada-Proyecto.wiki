
<p align="center"; size = 5>
  <FONT SIZE=3><b>Introducción</b></font>
</p>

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

![](https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/ingreso_laboral.jpeg)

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
![](https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/summary_ingreso.jpeg)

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

# Análisis del data sin Outliers

Con la ayuda de una consulta SQL y generando una vista temporal del nuevo data `newDataSinOutliers` se procede a realizar en la consulta un `SELECT` de la columna `ingreso_laboral` y un `FROM` de la vista temporal creada para luego con un `.summary()` revisar que los valores obtenidos no se encuentren exagerados.

```scala
newDataSinOutliers.createOrReplaceTempView("AnalisisSQL5")
spark.sql("""
  SELECT ingreso_laboral
  FROM AnalisisSQL5
""").summary().show
```

Ahora que se ha confirmado que la nueva data no tiene datos outliers se procede a realizar el análisis respectivo de los datos, en donde con la ayuda de una consulta SQL con la previa vista temporal ya echa. Se realiza un `SELECT` de la columna `etnia` y un `COUNT` para contar cuantos datos hay en cada etnia y para esto nos ayudamos de la función `GROUP BY`la cual permite agrupar los datos y para terminar la consulta se realiza un `ORDER BY` para ordenar los datos por la etnia con la intención de saber que etnias son en donde mas se ha encuestado; se procede a presentar con el `.show` los resultados y con un `display()` para mejorar la visualización se presenta de manera gráfica.

```scala
val dataEtnias = spark.sql("""
  SELECT etnia, COUNT(*) total
  FROM AnalisisSQL5
  GROUP BY etnia
  ORDER BY COUNT(*) DESC
""")
dataEtnias.show
```

```scala
display(dataEtnias)
```

![](https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/etnia.jpeg)

### 1.Cuantos son los hombres y mujeres que hay en cada una de las 2 primeras etnias mas nombradas en cada año

En la consulta previa de SQL ya se sabe cuales son las etnias mas nombradas y para el análisis se necesita las 2 primeras que llegan a ser la **Mestiza** e **Indígena**. Se procede a guardar en 2 variables diferentes cada una de las etnias ya mencionadas, en la variable `dataEtniaMas1` los datos de mestizos y en la variable `dataEtniaMas2`los datos de los indígenas y con la ayuda de un `.where()`que hace referencia a la columna `etnia` y con la ayuda del **===** se establece si es que pertenece ya sea a `$"etnia" === "6 - Mestizo"` o `$"etnia" === "1 - Indígena"` para guardar en su respectiva variable solamente los datos que les pertenecen a cada una. 
 
```scala
val dataEtniaMas1 = newDataSinOutliers.where($"etnia" === "6 - Mestizo")
val dataEtniaMas2 = newDataSinOutliers.where($"etnia" === "1 - Indígena")
```

Para proceder con la consulta en una variable `dataGeneroMestizos` se realiza un `.pivot()` del data `dataEtniaMas1`en la columna `genero` para que saque los únicos valores que contenga, además se realiza un `groupBy()`y un `orderBy()` de la columna `anio` para que agrupe y ordene mediante un `.count()` los datos de los mestizos.

```scala
val dataGeneroMestizos = dataEtniaMas1.groupBy("anio").pivot("genero").count().orderBy("anio")
```
Teniendo en cuenta la anterior consulta se procede a guardar dentro de la variable `dataGeneroIndigenas` la misma consulta anteriormente generada pero esta vez para la data de los "Indígenas" llamada `dataEtniaMas2`.

```scala
val dataGeneroIndigenas = dataEtniaMas2.groupBy("anio").pivot("genero").count().orderBy("anio")
```

Para terminar de responder esta pregunta y mostrar de una mejor manera los valores obtenidos se usa la función `display()` con la finalidad de que nos muestre gráficamente los datos.

```scala
display(dataGeneroMestizos)
```

```scala
display(dataGeneroIndigenas)
```

### 2.Cuantos hombres y mujeres hay en el área urbana y rural de cada una de las 2 etnias. 

Para ayudar en la respuesta a la siguiente pregunta mediante una consulta SQL se realiza un `SELECT DISTINC` de la columna `area` para sacar cuales son los únicos valores que posee esta. 

```scala
spark.sql("""
    SELECT DISTINCT area
    FROM AnalisisSQL1
""").show
```

![](https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/area.jpeg)

Con respecto a la anterior consulta SQL y como se puede visualizar en la imagen se procede a responder lo que dice la pregunta con un `.pivot()` de la columna `genero`, en este caso un `.groupBy()` y un `.orderBy()` de la columna `area` para que agrupe y ordene por esta en los que se refiere a los "Mestizos".

```scala
val dataAreaMestizos = dataEtniaMas1.groupBy("area").pivot("genero").count().orderBy("area")
```

Para seguir contestando la pregunta mencionada se procede a realizar lo mismo que la anterior consulta pero esta vez con la data que involucra a los "Indígenas" 

```scala
val dataAreaIndigenas = dataEtniaMas2.groupBy("area").pivot("genero").count().orderBy("area")
```
Y de la misma forma que la anterior consulta para una mejor visualización se utiliza la función `display()` para mostrar los datos de los mestizos e indígenas.

```scala
display(dataAreaMestizos)
```

```scala
display(dataAreaIndigenas)
```

### 3.Cual es el valor promedio de ingreso que ganan los hombres y mujeres del área urbana y rural de cada una de las 2 etnias mas nombradas

Con la data de los "Mestizos" `dataEtniaMas1` y para conocer el promedio de ingreso que tienen se realiza lo mismo que se a estado utilizando un `.pivote()` de la columna `genero`, un `groupBy`y `orderBy()` de la columna `area` para agrupar y ordenar los datos por esta columna, pero en este caso se realiza un `.avg()` a la columna `ingreso_laboral` para que se muestre el promedio del ingreso de los hombres y mujeres.  

```scala
val dataIngresoAvgMestizos = dataEtniaMas1.groupBy("area").pivot("genero").avg("ingreso_laboral").orderBy("area")
```
Continuando con la respuesta a la pregunta se realiza lo mismo que la anterior consulta pero esta vez que apunte a la data de los "Indígenas" `dataEtniaMas2``.

```scala
val dataIngresoAvgIndigenas = dataEtniaMas2.groupBy("area").pivot("genero").avg("ingreso_laboral").orderBy("area")
```
Y de la misma forma para mostrar de mejor manera los datos y saber si los hombres o mujeres tienen un promedio de ingreso mayor en cada área se hace uso del `display()`.

```scala
display(dataIngresoAvgMestizos)
```

```scala
display(dataIngresoAvgIndigenas)
```

### 4.Cual es la ocupación mas nombrada entre los hombres y mujeres de las 2 etnias en el área urbana y rural

Se realiza una consulta SQL aparte para los hombres y mujeres de cada área de la etnia **mestizos**, en donde la vista temporal esta realizada a `dataEtniaMas1`. Para la consulta con la ayuda de un `SELECT` se hace el llamado a la columna grupo_ocupacion y se realiza un `COUNT` que con la ayuda del `GROUP BY` va a ir contando en cada ocupación cuantos datos hay, el `FROM` apunta a la vista creada, ademas se le añade un `WHERE` con las condiciones a tener en cuenta, en este primer caso genero debe ser igual a `1 - Hombre` y el área `1 - Urbana` y por ultimo realizamos un `ORDER BY ` para que nos presente las ocupaciones de mayor a menor. Lo mismo se realiza para las mujeres del área urbana solo que aquí el genero es igual a `2 - Mujer`. Ya teniendo esta dos consultas para realizar el del área rural, vasta con realizar el mismo código pero cambiando en el `WHERE` el área a `2 - Rural`.

```scala
dataEtniaMas1.createOrReplaceTempView("ocupacioMestizosSQL")
val dataOcupacionMestizosU_H = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacioMestizosSQL
  WHERE genero = '1 - Hombre'
    AND area = '1 - Urbana'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

val dataOcupacionMestizosU_M = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacioMestizosSQL
  WHERE genero = '2 - Mujer'
    AND area = '1 - Urbana'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

val  dataOcupacionMestizosR_H = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacioMestizosSQL
  WHERE genero = '1 - Hombre'
    AND area = '2 - Rural'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

val  dataOcupacionMestizosR_M = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacioMestizosSQL
  WHERE genero = '2 - Mujer'
    AND area = '2 - Rural'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

println("Ocupacion Hombres area Urbana")
dataOcupacionMestizosU_H.show(false)
println("Ocupacion Mujeres area Urbana")
dataOcupacionMestizosU_M.show(false)
println("Ocupacion Hombres area Rural")
dataOcupacionMestizosR_H.show(false)
println("Ocupacion Mujeres area Rural")
dataOcupacionMestizosR_M.show(false)
```

A continuación para la parte de los indígenas se realiza las mismas cuatro consultas hechas para los mestizos pero aquí la vista temporal es del data `dataEtniaMas2` y el `FROM` apunta a esta vista nueva.

```scala
dataEtniaMas2.createOrReplaceTempView("ocupacionIndigenasSQL")
val dataOcupacionIndigenasU_H = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacionIndigenasSQL
  WHERE genero = '1 - Hombre'
    AND area = '1 - Urbana'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

val dataOcupacionIndigenasU_M = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacionIndigenasSQL
  WHERE genero = '2 - Mujer'
    AND area = '1 - Urbana'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

val  dataOcupacionIndigenasR_H = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacionIndigenasSQL
  WHERE genero = '1 - Hombre'
    AND area = '2 - Rural'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

val  dataOcupacionIndigenasR_M = spark.sql("""
  SELECT grupo_ocupacion , COUNT(*) as total
  FROM ocupacionIndigenasSQL
  WHERE genero = '2 - Mujer'
    AND area = '2 - Rural'
  GROUP BY grupo_ocupacion
  ORDER BY COUNT(*) DESC
""")

println("Ocupacion Hombres area Urbana")
dataOcupacionIndigenasU_H.show(false)
println("Ocupacion Mujeres area Urbana")
dataOcupacionIndigenasU_M.show(false)
println("Ocupacion Hombres area Rural")
dataOcupacionIndigenasR_H.show(false)
println("Ocupacion Mujeres area Rural")
dataOcupacionIndigenasR_M.show(false)
```

### 5.Cuál es el ingreso máximo que ganan los hombres y mujeres de cada etnia seleccionada en el área urbana y rural.

De la data que contiene la información de la etnia mestizos `dataEtniaMas1`, se realiza un `.pivot()` de la columna `genero`, ademas se le aplica un `.max()` para sacar el valor máximo de `ingreso_laboral`, en donde se agrupa con `.groupBy()` y ordena con `.orderBy()` por área. No se saca el mínimo del ingreso ya que como observamos en una de las consultas anteriores este tiene un valor de cero.

```scala
val dataIngresoMaxMestizos = dataEtniaMas1.groupBy("area").pivot("genero").max("ingreso_laboral").orderBy("area")
dataIngresoMaxMestizos.show
```

![](https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/maxingresoMestizos.jpeg)

Al igual que la consulta anterior, de la data que contiene la información de los indígenas `dataEtniaMas2`, se le aplica las mismas funciones para sacar el máximo que ganan los hombres y mujeres.

```scala
val dataIngresoMaxIndigenas = dataEtniaMas2.groupBy("area").pivot("genero").max("ingreso_laboral").orderBy("area")
dataIngresoMaxIndigenas.show
```
![](https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/maxingresoIndi.jpeg)

### 6.En que ocupación gana el máximo el hombre y la mujer de las 2 etnias en cada área

Con la ayuda de la consulta realizada en la pregunta anterior y con la de la pregunta cuatro con respecto a las etnias mestizos, se procede a mostrar en que ocupación ganan el máximo los hombres y mujeres de cada área, y para esto usamos la función `.select()` en donde se menciona la columna `grupo_ocupacion` y la función `.where()` la cual contiene la columna de `ingreso_laboral`, en donde los mestizos están ganando esos ingresos, ademas esta contiene la columna `genero` en donde por cada area se especifica si queremos sacar de los hombres o mujeres y por ultimo contiene la columna `area` para especificar si queremos que saque del area rural o urbana. Pero como solo se requiere las ocupaciones no es necesario que se repitan en la misma consulta y para esto se aplica un `.distinct`.

```scala
dataEtniaMas1.select($"grupo_ocupacion".as("Hombres con Ingreso max del area Urbana")).where($"genero" === "1 - Hombre" && $"area" === "1 - Urbana" && $"ingreso_laboral" === "2784").distinct.show(false)
dataEtniaMas1.select($"grupo_ocupacion".as("Mujeres con Ingreso max del area Urbana")).where($"genero" === "2 - Mujer" && $"area" === "1 - Urbana" && $"ingreso_laboral" === "2790").distinct.show(false)
dataEtniaMas1.select($"grupo_ocupacion".as("Hombres con Ingreso max del area Rural")).where($"genero" === "1 - Hombre" && $"area" === "2 - Rural" && $"ingreso_laboral" === "2783").distinct.show(false)
dataEtniaMas1.select($"grupo_ocupacion".as("Mujeres con Ingreso max del area Rural")).where($"genero" === "2 - Mujer" && $"area" === "2 - Rural" && $"ingreso_laboral" === "2766").distinct.show(false)
```

Para la obtención de la ocupación en donde están ganando el máximo los hombres y mujeres indígenas de cada área, se realiza la misma operación que se hizo para los mestizos, pero aquí los `.where()` contienen los ingresos máximos de los indígenas y los datas pertenecen a estos mismos.

```scala
dataEtniaMas2.select($"grupo_ocupacion".as("Hombres con Ingreso max del area Urbana")).where($"genero" === "1 - Hombre" && $"area" === "1 - Urbana" && $"ingreso_laboral" === "2764").distinct.show(false)
dataEtniaMas2.select($"grupo_ocupacion".as("Mujeres con Ingreso max del area Urbana")).where($"genero" === "2 - Mujer" && $"area" === "1 - Urbana" && $"ingreso_laboral" === "2780").distinct.show(false)
dataEtniaMas2.select($"grupo_ocupacion".as("Hombres con Ingreso max del area Rural")).where($"genero" === "1 - Hombre" && $"area" === "2 - Rural" && $"ingreso_laboral" === "2790").distinct.show(false)
dataEtniaMas2.select($"grupo_ocupacion".as("Mujeres con Ingreso max del area Rural")).where($"genero" === "2 - Mujer" && $"area" === "2 - Rural" && $"ingreso_laboral" === "2741").distinct.show(false)
```

### 7.En que rama de actividad se encuentran ganando el ingreso máximo los hombres y mujeres de las 2 etnias trabajadas dentro de cada área

Ahora que ya sabemos en que ocupación están ganando el máximo los hombres y mujeres de cada área de la etnia mestizos. Se procede a consultar la rama de actividad en donde se encuentran ganando ese ingreso, y aquí de la misma forma que la anterior pregunta nos ayudamos de un `.select()` que apunta a `rama_actividad` y del `.where()` al cual ya le añadimos la columna `grupo_ocupacion` aparte del `ingreso_laboral` máximo, `genero` y `area`.

```scala
dataEtniaMas1.select($"rama_actividad".as("Actividad de Hombres del area Urbana")).where($"genero" === "1 - Hombre" && $"area" === "1 - Urbana" && $"grupo_ocupacion" === "02 - Profesionales científicos e intelectuales" && $"ingreso_laboral" === "2784").show(false)

dataEtniaMas1.select($"rama_actividad".as("Actividad de Mujeres del area Urbana")).where($"genero" === "2 - Mujer" && $"area" === "1 - Urbana" && ($"grupo_ocupacion" === "02 - Profesionales científicos e intelectuales" || $"grupo_ocupacion" === "03 - Técnicos y profesionales de nivel medio") && $"ingreso_laboral" === "2790").show(false)

dataEtniaMas1.select($"rama_actividad".as("Actividad de Hombres del area Rural")).where($"genero" === "1 - Hombre" && $"area" === "2 - Rural" && $"grupo_ocupacion" === "02 - Profesionales científicos e intelectuales" && $"ingreso_laboral" === "2783").show(false)

dataEtniaMas1.select($"rama_actividad".as("Actividad de Mujeres del area Rural")).where($"genero" === "2 - Mujer" && $"area" === "2 - Rural" && $"grupo_ocupacion" === "02 - Profesionales científicos e intelectuales" && $"ingreso_laboral" === "2766").show(false)
```

Se procede a realizar lo mismo que la anterior consulta realizada para los mestizos pero dándole en el `.where`()` los datos obtenidos para los indígenas con respecto al `ingreso_laboral` máximo y el `grupo_ocupacion` que más ejercen.

```scala
dataEtniaMas2.select($"rama_actividad".as("Actividad de Hombres del area Urbana")).where($"genero" === "1 - Hombre" && $"area" === "1 - Urbana" && $"grupo_ocupacion" === "05 - Trabajad. de los servicios y comerciantes" && $"ingreso_laboral" === "2764").show(false)

dataEtniaMas2.select($"rama_actividad".as("Actividad de Mujeres del area Urbana")).where($"genero" === "2 - Mujer" && $"area" === "1 - Urbana" && $"grupo_ocupacion" === "05 - Trabajad. de los servicios y comerciantes" && $"ingreso_laboral" === "2780").show(false)

dataEtniaMas2.select($"rama_actividad".as("Actividad de Hombres del area Rural")).where($"genero" === "1 - Hombre" && $"area" === "2 - Rural" && $"grupo_ocupacion" === "01 - Personal direct./admin. pública y empresas" && $"ingreso_laboral" === "2790").show(false)

dataEtniaMas2.select($"rama_actividad".as("Actividad de Mujeres del area Rural")).where($"genero" === "2 - Mujer" && $"area" === "2 - Rural" && $"grupo_ocupacion" === "02 - Profesionales científicos e intelectuales" && $"ingreso_laboral" === "2741").show(false)
```

### 8.Cuántos mestizos e indígenas ganan por encima de la media

Dentro de una consulta SQL en donde la vista temporal es del `dataEtniaMas1`, se procede a sacar con la ayuda de un `SELECT` la media o promedio de la columna `ingreso_laboral` de los mestizos, en donde el `FROM` apunta a la vista creada.

```scala
spark.sql("""
  SELECT AVG(ingreso_laboral)
  FROM ocupacioMestizosSQL
""").show
```

Una vez obtenido el promedio del ingreso de los mestizos se procede a guardar en una variable `dataMesMedia` todos los datos en donde con la ayuda de un `.where()` se especifica que solo escoja a aquellos que ganan por encima de la media.

```scala
val dataMesMedia = dataEtniaMas1.where($"ingreso_laboral" > "473.0471361714346")
println(dataMesMedia.count)
```

Para sacar la media del ingreso que ganan los indígenas, se realiza la misma consulta SQL hecha para los mestizos pero la visa apunta a `dataEtniaMas2` y el `FROM` a esta vista creada.

```scala
spark.sql("""
  SELECT AVG(ingreso_laboral)
  FROM ocupacionIndigenasSQL
""").show
```

Una vez obtenida la media, se guarda en una variable `dataIndiMedia` aquellos datos en donde los indígenas estén ganando por encima del promedio y para esto le especificamos dentro del `.where()` que `ingreso_laboral` debe ser mayor a la media.

```scala
val dataIndiMedia = dataEtniaMas1.where($"ingreso_laboral" > "289.2507961613269")
println(dataIndiMedia.count)
```

### 9.De acuerdo a la pregunta anterior por cada año muestre cuantos son hombres y mujeres.

Como se puede observar en la pregunta anterior se guardo en un data `dataMesMedia` a aquellos de la etnia mestizos que ganan por encima de la media. 

Teniendo eso en cuenta se procede a realizar un `pivot()` de `genero`, un `.count()` para contar los datos por año en donde ademas se realiza un `.groupBy()` y un `.orderBy()` de `anio`, para que los datos se agrupen y ordenen por esta columna. Y para culminar esta información se guarda en una variable `dataMediaF1` y se presenta gráficamente los datos con la ayuda del `display()`.

```scala
val dataMediaF1 = dataMesMedia.groupBy("anio").pivot("genero").count().orderBy("anio")
dataMediaF1.show
```

```scala
display(dataMediaF1)
```

Se realiza lo mismo que la consulta anterior pero aquí se escogen los datos relacionados con los indígenas , es decir, del data `dataIndiMedia` y de la misma forma con `display()` se presentan los datos gráficamente. 

```scala
val dataMediaF2 = dataIndiMedia.groupBy("anio").pivot("genero").count().orderBy("anio")
dataMediaF2.show
```

```scala
display(dataMediaF2)
```




 
