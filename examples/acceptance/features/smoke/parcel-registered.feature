@stormbreaker-group/delivery @stormbreaker-requires/parcels
Feature: A parcel can be registered
  A smoke check that writes, all in axx's own steps. It opens a run and names the parcel it created,
  by the reference the service answered with. The parcels team's dispatcher removes that parcel when
  the scenario ends, and checks it is gone, or the scenario fails.

  Scenario: A registered parcel is known by the reference the service answered with
    Given the parcels service with the following properties:
      | url | ${sys:parcels.url} |
    And a POST request to /parcels
    And a request payload using an application/json empty content template
    And the request payload properties are:
      | reference | PCL-70031518  |
      | sender    | Nimbus Prints |
    When the request is executed
    Then the response status code is 202
    And the response payload properties are:
      | reference | $>parcel |
    And the run creates "${var:parcel}" in parcels at /parcels
    Given a 2nd ordered GET request to /parcels/${var:parcel}
    When the 2nd ordered request is executed
    Then the 2nd ordered response status code is 200
    And the 2nd ordered response payload properties are:
      | reference | PCL-70031518  |
      | sender    | Nimbus Prints |
