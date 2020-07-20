<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/port.jpg">
  <br><br><b>UNIVERSIDAD TÉCNICA PARTICULAR DE LOJA
  <br><i>LA UNIVERSIDAD CATÓLICA DE LOJA</i>
  <br><br>Programación Avanzada
  <br><br>Ciencias de la Computación
  <br><br><i>Cuarto Ciclo</i>
  <br><br>Proyecto
  <br><br>Integrantes:
  <br><br><i>Jeferson Cueva
  <br>Jordy Esparza</i>
  <br><br>Docente:
  <br><br><i>Ing. Jorge Lopez</i>
  <br><br>Abril/2020 - Agosto/2020
  </b>
</p>


# Big Data
<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/Big-data-830x553.jpg">
  <br>
</p>

## Definición

El Big Data es el análisis masivo de datos. Una cuantía de datos, tan sumamente grande, que las aplicaciones de software de procesamiento de datos que tradicionalmente se venían usando no son capaces de capturar, tratar y poner en valor en un tiempo razonable.[1]

En otras palabras podemos decir que Big Data es un término de carácter evolutivo que describe cualquier cantidad voluminosa de datos los cuales pueden ser estructurados (tienen perfectamente definido la longitud, el formato y el tamaño de sus datos), semiestructurados (no presenta una estructura perfectamente definida, pero si presentan una organización definida en sus metadatos) y no estructurados (no tienen un formato específico) que permiten ser extraídos para obtener la información.

## Funcionalidad del Big Data

Consta de 3 pasos que abren paso a nuevas oportunidades, las cuales son:

1. __Integrar__: tiene la funcionalidad de concretar datos de numerosas fuentes y aplicaciones distintas, para lo cual es necesario incorporar los datos, procesarlos y asegurarse de que estén formateados y disponibles de tal forma que los analistas puedan utilizarlos.

2. __Gestionar__: el Big Data requiere almacenamiento y para lo cual se puede usar la nube y on premises. Sin embargo en la actualidad las personas usan mas la nube por el simple echo de ser compatible con los requisitos tecnológicos actuales y además porque le permite incorporar recursos a medida que los vaya necesitando.

3. __Analizar__: permite realizar un análisis visual de los diversos conjuntos de datos y además seguirlos explorando para realizar nuevos descubrimientos.     

## Las 3 _V_ de Big Data

* __Volumen__: debido a que tiene que tratar con grandes volúmenes de datos no estructurados y de baja densidad como por ejemplo los datos de twitter, en donde para algunas organizaciones podría representar decenas de terabytes de datos.

* __Velocidad__: hace referencia al ritmo en el que recibe los datos y también a la aplicación de alguna acción, en donde la mayor velocidad de los datos se encuentra directamente en la memoria.

* __Variedad__: en este apartado se hace referencia a los distintos tipos de datos que hay disponibles, en la cual Big Data se encarga de transformarlos a datos no estructurados. Pero hay que tener en cuenta que si son datos de texto, audio o video se requerirá un preprocesamiento adicional para lograr obtener un significado y habilitar los metadatos.[2]
 
## Ventajas 

* Mejoran las tomas de decisiones, debido a que cuenta con un gran volumen de datos que ayudan a las organizaciones en la toma  de decisiones.

* Feedback a tiempo real, ya que permite recibir datos a tiempo real y contar con la información necesaria rápidamente.

* Conocimiento del mercado, debido a que permite conocer quienes son los consumidores y así poderse adelantar a sus necesidades.

## Desventajas

* Exceso de datos, debido a que en ocasiones se almacenan y analizan los datos de manera indiscriminada convirtiéndose en un obstáculo que ralentizará las tareas. 

* Ciberseguridad y la política de seguridad de datos.

# Apache Spark
<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/Apache-Spark.jpg">
  <br>
</p>

## Definición
Es un framework de programación que sirve para el procesamiento de datos distribuidos, diseñado para ser rápido y de propósito general, que garantizara una gran flexibilidad e interconexión con otros módulos de Apache. La parte de esencia de spark consta de diferentes APIs y módulos que se ha utilizado en todas la etapas de ciclo de vida del dato, en la que se puede incluir desde el soporte para el análisis interactivo de datos con SQL.[4]

## Funcionamiento de Apache Spark
Es un motor de procesamiento distribuido responsable de distribuir y monitorizar aplicaciones que llegan a constar de múltiples tareas de procesamiento de datos sobre varias maquinas de trabajo, que forman un cluster. Es posible leer los datos desde diferentes soluciones de almacenamiento como Amazon S3 o Google Storage, sistemas de almacenamiento distribuido como HDFS(Sistema de Ficheros Distribuidos de Hadoop), sistemas key-value como Apache Cassandra o buses de mensajes como Kafka(plataforma distribuida de trasmición de datos que permite publicar, almacenar y procesar flujos de registros).

## Características
* Esta integrado con Apache Hadoop.

* Trabaja en memoria, consiguiendo mayor velocidad de procesamiento.

* Nos proporciona API para Java, Scala, Python y R.

* Permite procesamiento en tiempo real de datos.

* Resilient Distributed Dataset (RDD), ya que usa la evaluación perezosa, lo que significa que en todas las transformaciones que vamos realizando sobre los RDD, no se resuelven, si no que se van almacenando en un grafo acíclico dirigido (DAG).[5]

## Componentes
* __Spark Core__: conjunto de librerías donde se apoya el resto de módulos, núcleo del framework.

* __Spark SQL__: es el modulo para el procesamiento de datos estructurados y semiestructurados, que servira para poder transformar y realizar operaciones sobre los dataframes.

* __Spark MLLib__: libreria que contiene numerosos algoritmos de Machine Learning.

* __Spark Graph__: permite el procesamiento e interacción con grafos. 

## Catalyst

<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/Arquitectura-Spark-SQL.png">
  <br>
</p>

Spark SQL fue diseñado con un optimizador llamado Catalyst basado en la programación funcional de Scala. Sus dos propósitos principales son: primero, añadir nuevas técnicas de optimización para resolver algunos problemas con “big data” y segundo, permitir a los desarrolladores ampliar y personalizarnm las funciones del optimizador.[8]

### Componentes Catalyst

* __Trees__: El tipo de datos principal en Catalyst son los tree. Cada tree está compuesto por nodes, y cada node tiene un nodetype y cero o más hijos. Estos objetos son inmutables y pueden ser manipulados con lenguaje funcional.

* __Rules__: El método de transformación aplica la función pattern matching recursivamente en todos los nodos del tree transformando cada patrón al resultado.  

## Catalyst en Spark SQL

Catalyst en Spark ofrece una optimización basada en reglas y basada en costes. La optimización basada en reglas indica cómo ejecutar la consulta a partir de un conjunto de reglas definidas. Mientras tanto, la optimización basada en costes genera múltiples planes de ejecución y los compara para elegir el de menor coste.

### Fases

* __Fases__: se empieza con una relación a ser procesada que puede ser de dos formas.  Una forma seria desde un AST (abstract syntax tree) retornado por un parseador SQL, y por otra otra parte a partir de un objeto DataFrame de la API de Spark SQL.

* __Plan lógico de optimización__: en esta fase se aplica la optimización basada en reglas al plan lógico. Es posible añadir nuevas reglas de forma sencilla.

* __Plan físico__: se toma el plan lógico y genera uno o más planes físicos usando los operadores físicos que coinciden con el motor de ejecución de Spark. El plan a ejecutarse se selecciona usando el modelo basado en costes

* __Generación de código__: es la fase final de la optimización de Spark SQL. Para ejecutar en cada máquina, es necesario la generación de código Java bytecode.


# EDA

<p align="center">
  <br>
  <img src="https://github.com/jecueva1997/ProgramacionAvanzada-Proyecto/blob/master/IMG/grafpython.jpg">
  <br>
</p>

Es un método de análisis de los conjuntos de datos para resumir sus principales características. El EDA se utiliza para ver lo que los datos pueden decirnos antes de la tarea de modelación. No es fácil mirar una columna de números o una hoja de cálculo y determinar las características importantes de los datos. Puede ser una labor tediosa, larga y no sencilla la de derivar conocimientos observando números sencillos. Por lo tanto se han ideado técnicas de análisis exploratorio de datos como ayuda en esta situación.[6]

El análisis exploratorio de datos (EDA) pueden ayudar a evaluar que datos podrían ser útiles y revelan las características a un desconocidas de dicho nuevo conjunto de datos, incluidos los requisitos de calidad y transformación de datos antes de que se pueda utilizar el análisis de datos. Antes de usar un conjunto de datos con cualquier algoritmo, es esencial comprender como se ven los datos y cuales son los casos limite y la distribución de cada atributo. [7]

EDA puede traducirse en un paso de limpieza posterior en restricciones o reglas que luego se aplican, la mayor parte proporciona estadísticas resumidas para cada atributo de forma independiente. 

## Métodos para realizar análisis exploratorio de datos

* __Datos univariantes (Univariate data)__: este tipo de datos consta de una sola variable, el análisis de datos univariantes es, la forma más simple de análisis, ya que la información trata solo con una cantidad que cambia, el objetivo principal es describir los datos y encontrar los patrones que existen dentro de ellos.

* __Datos bivariados (Bivariate data)__: este tipo de datos involucra dos variables diferentes, el análisis de este tipo de datos se ocupa de causas y relaciones y el análisis se realiza para descubrir la relación entre las dos variables. 

* __Datos multivariados (Multivariate data)__: este tipo de datos involucran tres o más variables, se clasifican en multivariados. Es similar al bivariado pero contiene más de una variable dependiente. Las formas de realizar el análisis de estos datos dependen de los objetivos a alcanzar. Algunas de las técnicas son análisis de regresión, análisis factorial o análisis de varianza multivariante (MANOVA)

## Tipos de variables

* __Variables cualitativas__: describen cualidades o atributos, ejemplo el color de pelo.

* __Variables cuantitativas discretas__: toman un numero pequeño de valores, normalmente enteros por ejemplo el número de hijos.

* __Variables cuantitativas continuas__: toman valores en un intervalo por ejemplo el tiempo hasta que llega un autobús. 

## Ventajas del EDA

* Averiguar los tipos de datos antes de usarlos.

* Obtener métricas de calidad de datos.

* Obtener una evaluación temprana de las dificultades para crear reglas comerciales.

* Descubrir patrones de valor y distribuciones.

* Comprender los desafíos de datos lo mas pronto posible para evitar demoras.

* Mejora la capacidad de buscar los datos.

## DataFrame

Es una coleccion distribuida de datos organizados en columnas con nombres, es conceptual mente equivalente a una tabla en una base de datos relacional, pero con optimizaciones mas completas. Los marcos de datos se puede construir a partir de una amplia gama de fuentes como: archivos de datos estructurados, tablas en Hive, bases de datos externas o RDD existentes.

Los datos de almacenan en RDD (con esquema), lo que significa que también puede procesar los marcos de datos con las API RDD originales, así como algoritmos y utilidades en MLLib. Una de las funciones útiles para Spark DataFrames es el método de descripción que devuelve estadísticas en resumen para columnas solo numéricas en el marco de datos de origen, los resultados proporcionan información sobre los datos faltantes y el tipo de rango de datos.

### Referencias
[1] https://www.masterbigdataucm.com/que-es-big-data/

[2] https://www.oracle.com/es/big-data/what-is-big-data.html

[3] https://www.master-bigdata.com/ventajas-y-desventajas-big-data/

[4] https://www.icemd.com/digital-knowledge/articulos/apache-spark-introduccion-que-es-y-como-funciona/

[5] https://openwebinars.net/blog/que-es-apache-spark/

[6] https://unipython.com/que-es-el-analisis-exploratorio-de-datos/

[7] http://www.bigdatareflections.net/blog/?p=111


