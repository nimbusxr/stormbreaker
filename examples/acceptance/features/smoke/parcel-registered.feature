@stormbreaker-group/delivery @stormbreaker-requires/parcels
Feature: A registered parcel can be looked up
  A smoke check that writes, all in axx's own steps. It opens a run and names the parcel it created,
  by the reference the service answered with. The parcels team's dispatcher removes that parcel when
  the scenario ends, and checks it is gone, or the scenario fails.

  Scenario: A shop looks up the parcel it registered
    Given the parcels service with the following properties:
      | url | ${sys:parcels.url} |
    And a POST request to /parcels
    And a request payload using an application/json empty content template
    And the request payload properties are:
      | reference | PCL-70031518  |
      | sender    | Nimbus Prints |
    And the request is executed
    And the response payload properties are:
      | reference | $>parcel |
    And the run creates "${var:parcel}" in parcels at /parcels
    And a 2nd ordered GET request to /parcels/${var:parcel}
    When the 2nd ordered request is executed
    Then the 2nd ordered response status code is 200
    And the 2nd ordered response payload properties are:
      | reference | PCL-70031518  |
      | sender    | Nimbus Prints |
